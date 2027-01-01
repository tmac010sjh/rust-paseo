#!/usr/bin/env python3
"""Regression tests for the v0.21 full API/CLI/WS parity matrix."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

# Direct file invocation and unittest discovery should import the same module.
MODULE_PATH = Path(__file__).resolve().parents[1] / "parity" / "matrix.py"
sys.path.insert(0, str(MODULE_PATH.parents[2]))
try:
    from scripts.parity import cli_behavior as behavior, coverage_report as coverage, matrix
finally:
    sys.path.pop(0)


class HelpParserTests(unittest.TestCase):
    def test_commander_help_options_commands_and_wrapped_descriptions(self):
        parsed = matrix.parse_cli_help(
            """Usage: paseo [options] [command]

Options:
  -o, --format <format>  output format: table, json (default: \"table\")
  --host <host>          Select the target
                         endpoint and preserve the full description
  -h, --help             display help

Commands:
  run [options] <prompt>  Create an agent
  daemon [options]        Manage daemon
"""
        )
        self.assertEqual(parsed["usage"], "Usage: paseo [options] [command]")
        self.assertEqual([item["name"] for item in parsed["commands"]], ["daemon", "run"])
        format_option = next(item for item in parsed["options"] if item["id"] == "--format")
        self.assertEqual(format_option["short"], "-o")
        self.assertEqual(format_option["value"], "format")
        self.assertEqual(format_option["default"], "table")
        host = next(item for item in parsed["options"] if item["id"] == "--host")
        self.assertIn("preserve the full description", host["description"])

    def test_descriptionless_rows_aliases_and_deep_continuations(self):
        page = matrix.parse_cli_help("""Usage: paseo demo [options] [command]
Options:
  --label <name>
  --json               Same as
                       --format json
Commands:
  ls [options]         Long description
                       with  two spaces
  add [options] <connection>
  install|i [options]  Install
  rm
""")
        commands = {c["name"]: c for c in page["commands"]}
        self.assertEqual(set(commands), {"ls", "add", "install", "rm"})
        self.assertEqual(commands["ls"]["description"], "Long description with two spaces")
        self.assertEqual(commands["add"]["signature"], "add [options] <connection>")
        self.assertEqual(commands["install"]["aliases"], ["i"])
        self.assertEqual(commands["rm"]["description"], "")
        self.assertEqual([(o["id"], o["value"]) for o in page["options"]], [("--json", None), ("--label", "name")])

    def test_schema_field_parser_preserves_optional_nullable_and_required(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "messages.d.ts"
            source.write_text(
                "export declare const DemoRequestSchema: z.ZodObject<{\n"
                "    type: z.ZodLiteral<\"demo.request\">;\n"
                "    required: z.ZodString;\n"
                "    maybe: z.ZodOptional<z.ZodNullable<z.ZodString>>;\n"
                "}, z.core.$strip>;\n"
                "export declare const DemoResponseSchema: z.ZodObject<{\n"
                "    type: z.ZodLiteral<\"demo.response\">;\n"
                "}, z.core.$strip>;\n",
                encoding="utf-8",
            )
            records = list(matrix._schema_blocks(source, root))
        self.assertEqual(records[0]["wire"], "demo.request")
        fields = {item["name"]: item for item in records[0]["fields"]}
        self.assertTrue(fields["required"]["required"])
        self.assertFalse(fields["maybe"]["required"])
        self.assertTrue(fields["maybe"]["nullable"])

    def test_schema_catalog_indexes_declaration_boundaries_without_cross_contamination(self):

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "messages.d.ts"
            source.write_text(
                'export declare const FirstRequestSchema: z.ZodObject<{\n'
                '    type: z.ZodLiteral<"first.request">;\n'
                '    first: z.ZodString;\n'
                '}, z.core.$strip>;\n'
                'export declare const MiddleType: string;\n'
                'export declare const SecondRequestSchema: z.ZodObject<{\n'
                '    type: z.ZodLiteral<"second.request">;\n'
                '    second: z.ZodNumber;\n'
                '}, z.core.$strip>;\n',
                encoding="utf-8",
            )
            records = list(matrix._schema_blocks(source, root))
        self.assertEqual([record["wire"] for record in records], ["first.request", "second.request"])
        self.assertEqual([field["name"] for field in records[0]["fields"]], ["type", "first"])
        self.assertEqual([field["name"] for field in records[1]["fields"]], ["type", "second"])

    def test_regular_file_filter_accepts_compound_dts_suffix(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "schema.d.ts").write_text("declare const A: string;", encoding="utf-8")
            (root / "schema.ts").write_text("export {};", encoding="utf-8")
            self.assertEqual([path.name for path in matrix._iter_regular_files(root, (".d.ts",))], ["schema.d.ts"])


class ComparisonTests(unittest.TestCase):
    def test_cli_repairs_keep_command_scoped_ids_and_option_severity(self):
        pages = [
            matrix.parse_cli_help(
                "Usage: paseo " + command + " [options]\n\nOptions:\n  --home <path>  Home\n",
                (command,),
            )
            for command in ("run", "send")
        ]
        rust_pages = [
            matrix.parse_cli_help("Usage: paseo " + command + " [options]\n", (command,))
            for command in ("run", "send")
        ]
        items, repairs = matrix.compare_cli(
            {"available": True, "pages": pages},
            {"available": True, "commands": [], "help_pages": {"pages": rust_pages}},
        )
        option_repairs = [repair for repair in repairs if repair["subject"] == "--home"]
        self.assertEqual({repair["id"] for repair in option_repairs}, {
            "repair:cli:run:option:--home", "repair:cli:send:option:--home",
        })
        by_id = {item["id"]: item for item in items}
        self.assertEqual(len({repair["id"] for repair in repairs}), len(repairs))
        for repair in option_repairs:
            item = by_id[repair["item_id"]]
            self.assertEqual(repair["severity"], item["severity"])
            self.assertEqual(repair["severity"], "high")
            self.assertIn(" ".join(item["path"]), repair["action"])

    def test_command_positional_signatures_require_runtime_evidence(self):
        def cli(signature):
            return {"available": True, "pages": [
                matrix.parse_cli_help("Usage: paseo [command]\n\nCommands:\n  " + signature + "  Send input\n"),
                matrix.parse_cli_help("Usage: paseo " + signature + "\n", ("send",)),
            ]}

        upstream = cli("send [options] <id> [text...]")
        for signature, expected in [
            ("send [OPTIONS] <ID> [TEXT...]", "match"),
            ("send [options] [id] [text...]", "changed"),
            ("send [options] [text...] <id>", "changed"),
            ("send [options] <id> [text]", "changed"),
        ]:
            with self.subTest(signature=signature):
                items, repairs = matrix.compare_cli(upstream, {"available": True, "commands": [], "help_pages": cli(signature)})
                command = next(item for item in items if item["id"] == "cli:send")
                self.assertEqual(command["status"], expected)
                self.assertEqual(len(repairs), int(expected == "changed"))
                self.assertEqual(command["arguments"]["rust"], signature)

        items, repairs = matrix.compare_cli(upstream, {
            "available": True, "commands": [{"name": "send", "path": ["send"]}],
        })
        self.assertEqual(next(item for item in items if item["id"] == "cli:send")["status"], "unverified")
        self.assertEqual(repairs, [])

    def test_cli_saved_child_usage_distinguishes_parent_shorthand_groups_and_positionals(self):
        root = MODULE_PATH.parent
        upstream = matrix._load_json(root / "contracts.json")["cli"]
        help_pages, evidence = matrix._saved_rust_help(root / "traces/rust-cli-help.json")
        self.assertEqual(evidence["source"], "saved")
        self.assertEqual(evidence["binary_sha256"], help_pages["binary_sha256"])
        items, repairs = matrix.compare_cli(upstream, {"available": True, "help_pages": help_pages})
        by_id = {item["id"]: item for item in items if item["kind"] == "command"}
        repair_ids = {repair["item_id"] for repair in repairs}
        for name in ("run", "logs", "inspect", "archive"):
            for prefix in ("cli:", "cli:agent."):
                item = by_id[prefix + name]
                self.assertEqual(item["arguments"]["rust"], name)
                self.assertEqual(item["status"], "match")
                self.assertNotIn(item["id"], repair_ids)
        for name, difference in [("project.create", "positional"), ("project.delete", "positional_label"),
                                 ("workspace.archive", "positional_label"), ("agent", "subcommand"),
                                 ("import", "explicit_options")]:
            item = by_id["cli:" + name]
            self.assertEqual(item["status"], "changed")
            self.assertEqual(item["arguments"]["differences"], [difference])
            self.assertIn(item["id"], repair_ids)
        imported = by_id["cli:import"]["arguments"]["rust_contract"]
        self.assertEqual(imported["explicit_options"], ["--provider"])
        self.assertEqual(imported["positional"], ["<id>"])
        for name in ("send", "agent.send", "stop", "agent.stop"):
            item = by_id["cli:" + name]
            self.assertEqual(item["status"], "unverified")
            self.assertEqual(item["arguments"]["rust_contract"]["unverified"], "alternative_group")
            self.assertNotIn(item["id"], repair_ids)

    def test_missing_unrelated_or_conflicting_usage_cannot_prove_compatibility(self):
        path = ("inspect",)
        parent = matrix.parse_cli_help("Usage: paseo\n\nCommands:\n  inspect <id>  Inspect\n")
        child = matrix.parse_cli_help("Usage: paseo inspect <id>", path)
        for usage in (None, "Usage: rust-paseo inspect-other <ID>", "Usage: rust-paseo inspect [ID]",
                      "Usage: rust-paseo inspect --unknown <ID>"):
            pages = [parent] if usage is None else [parent, matrix.parse_cli_help(usage, path)]
            items, repairs = matrix.compare_cli({"available": True, "pages": [parent, child]}, {"help_pages": {"pages": pages}})
            self.assertEqual(items[0]["status"], "unverified", usage)
            self.assertFalse(repairs)

    def test_saved_help_refuses_missing_hash_incomplete_and_duplicate_pages(self):
        saved = matrix._load_json(MODULE_PATH.parent / "traces/rust-cli-help.json")
        capture = saved["help_pages"]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "help.json"
            for replacement in ({"binary_sha256": None}, {"failures": [{"path": ["agent"]}]},
                                {"page_count": 2, "pages": [capture["pages"][0]] * 2}):
                matrix._write_json(path, {**saved, "help_pages": {**capture, **replacement}})
                with self.assertRaises(matrix.MatrixError):
                    matrix._saved_rust_help(path)

    def test_cli_options_compare_captured_rust_help_and_keep_unavailable_unverified(self):
        upstream_page = matrix.parse_cli_help(
            """Usage: paseo agent send [options]\n\nOptions:\n  -m, --model <model>  Model name\n  --force              Force operation\n""",
            ("agent", "send"),
        )
        rust_page = matrix.parse_cli_help(
            """Usage: paseo agent send [options]\n\nOptions:\n  -m, --model <model>  Model name\n  --force <value>      Force operation\n  --extra               Rust-only option\n""",
            ("agent", "send"),
        )
        items, repairs = matrix.compare_cli(
            {"available": True, "pages": [upstream_page]},
            {"available": True, "commands": [], "help_pages": {"pages": [rust_page]}},
        )
        options = {item["name"]: item for item in items if item["kind"] == "option"}
        self.assertEqual(options["--model"]["status"], "match")
        self.assertEqual(options["--force"]["status"], "changed")
        self.assertEqual(options["--extra"]["status"], "extra")
        self.assertEqual({item["subject"] for item in repairs if item["subject"].startswith("--")}, {"--force"})

        unavailable, _ = matrix.compare_cli(
            {"available": True, "pages": [upstream_page]},
            {"available": True, "commands": [], "help_pages": {"pages": []}},
        )
        self.assertTrue(all(item["status"] == "unverified" for item in unavailable if item["kind"] == "option"))

    def test_incomplete_cli_capture_is_explicitly_unverified(self):
        upstream_page = matrix.parse_cli_help(
            """Usage: paseo workspace create [options]\n\nOptions:\n  --home <path>  Home directory\n""",
            ("workspace", "create"),
        )
        upstream = {
            "available": True,
            "pages": [upstream_page],
            "failures": [{"path": ["daemon"], "returncode": 124, "stderr": "help probe timed out"}],
        }
        rust_help = matrix.parse_cli_help(
            """Usage: paseo workspace create [options]\n\nOptions:\n  --home <path>  Home directory\n""",
            ("workspace", "create"),
        )
        items, repairs = matrix.compare_cli(
            upstream,
            {"available": True, "commands": [{"name": "create", "path": ["workspace", "create"]}], "help_pages": {"pages": [rust_help]}},
        )
        discovery = next(item for item in items if item["id"] == "cli:discovery")
        workspace_option = next(item for item in items if item["id"].endswith("workspace.create:option:--home"))
        self.assertEqual(discovery["status"], "unverified")
        self.assertEqual(workspace_option["status"], "match")
        self.assertEqual(repairs, [])

        absent_page_items, _ = matrix.compare_cli(
            {"available": True, "pages": [], "failures": [{"path": ["daemon"]}]},
            {"available": True, "commands": []},
        )
        self.assertEqual(absent_page_items[0]["id"], "cli:discovery")
        self.assertEqual(absent_page_items[0]["status"], "unverified")

    def test_ws_missing_route_is_actionable_and_oos_is_not_treated_as_defect(self):
        upstream = [
            {"id": "ws:agent.get.request", "wire": "agent.get.request", "kind": "request", "schema": "AgentGetRequestSchema", "fields": [], "source": {"path": "protocol/dist/messages.d.ts"}},
            {"id": "ws:plugin.required.request", "wire": "plugin.required.request", "kind": "request", "schema": "PluginRequiredRequestSchema", "fields": [], "source": {"path": "protocol/dist/messages.d.ts"}},
        ]
        items, repairs = matrix.compare_ws(upstream, {"wire_names": ["agent.get.request"], "routes": {}, "fields": {}})
        by_name = {item["name"]: item for item in items}
        self.assertEqual(by_name["agent.get.request"]["status"], "missing")
        self.assertEqual(by_name["plugin.required.request"]["status"], "oos")
        self.assertEqual(len(repairs), 1)
        self.assertIn("crates/paseo-daemon/src/dispatch.rs", repairs[0]["targets"])

    def test_rust_generated_wire_struct_fields_are_extracted(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            protocol = root / "crates/paseo-protocol/src"
            protocol.mkdir(parents=True)
            (protocol / "generated.rs").write_text(
                'wire_literals! { DemoType { "demo.request" => DemoRequest } }\n'
                'wire_struct! { DemoRequest, 1, {\n'
                '    r#type: DemoType,\n'
                '    value: String,\n'
                '    maybe: Optional<Nullable<String>>,\n'
                '} }\n',
                encoding="utf-8",
            )
            result = matrix._rust_generated_contract(root)
        self.assertEqual(result["wire_names"], ["demo.request"])
        self.assertEqual([field["name"] for field in result["fields"]["demo.request"]], ["type", "value", "maybe"])
        self.assertEqual(result["fields"]["demo.request"][1]["type"], "string")
        self.assertEqual(result["fields"]["demo.request"][2]["type"], "optional<nullable<string>>")
        self.assertFalse(result["fields"]["demo.request"][2]["required"])
        self.assertTrue(result["fields"]["demo.request"][2]["nullable"])

    def test_ws_field_diff_reports_extra_fields_and_unavailable_evidence(self):
        upstream = [{"id": "ws:demo.request", "wire": "demo.request", "kind": "request", "fields": [{"path": "value", "name": "value", "type": "string", "required": True, "nullable": False}]}]
        items, repairs = matrix.compare_ws(upstream, {"wire_names": ["demo.request"], "routes": {"demo.request": [{}]}, "fields": {"demo.request": [{"path": "value", "type": "rust", "required": True, "nullable": False}, {"path": "unexpected", "type": "rust", "required": True, "nullable": False}]}})
        self.assertEqual(items[0]["field_diff"]["extra"], ["unexpected"])
        self.assertEqual(items[0]["status"], "changed")
        self.assertEqual(len(repairs), 1)

        unverified, _ = matrix.compare_ws(upstream, {"wire_names": ["demo.request"], "routes": {"demo.request": [{}]}, "fields": {}})
        self.assertEqual(unverified[0]["status"], "unverified")
        unknown_type, _ = matrix.compare_ws(upstream, {"wire_names": ["demo.request"], "routes": {"demo.request": [{}]}, "fields": {"demo.request": [{"path": "value", "type": "unknown", "required": True, "nullable": False}]}})
        self.assertEqual(unknown_type[0]["status"], "unverified")
        self.assertEqual(unknown_type[0]["field_diff"]["unverified"], ["value"])

    def test_saved_node_status_trace_is_redacted_and_keeps_public_feature_bits(self):
        trace_path = Path(__file__).resolve().parents[1] / "parity" / "traces" / "node-daemon-status.json"
        raw = trace_path.read_text(encoding="utf-8")
        trace = json.loads(raw)
        self.assertTrue(trace["complete"])
        responses = [record["message"]["message"] for record in trace["records"] if record["direction"] == "response"]
        self.assertEqual([message["type"] for message in responses], ["status", "daemon.get_status.response"])
        self.assertIs(responses[0]["payload"]["features"]["daemonPasswordManagement"], True)
        self.assertEqual(trace["records"][0]["message"]["auth"]["token"], "<redacted>")
        self.assertIn("127.0.0.1:<port>", raw)
        self.assertIn('"nodePath": "<path>"', raw)
        self.assertNotIn("/home/ubuntu/", raw)
        self.assertNotRegex(raw, r'"token":\s*"[A-Za-z0-9_-]{43}"')

    def test_saved_dual_status_trace_tracks_wire_differences_not_request_drift(self):
        base = MODULE_PATH.parent
        requests = matrix._load_json(base / "requests/daemon-status.json")
        node = matrix._read_trace(base / "traces/node-daemon-status.json")
        path = base / "traces/rust-daemon-status.json"
        rust = matrix._read_trace(path)
        evidence = matrix._load_json(path)
        self.assertTrue(evidence["complete"])
        self.assertRegex(evidence["binary_sha256"], r"^[a-f0-9]{64}$")
        self.assertRegex(evidence["source_revision"], r"^[a-f0-9]{40}$")
        self.assertNotRegex(json.dumps(evidence), r"/home/ubuntu/|paseo-parity-rust-|127\.0\.0\.1:\d+")
        self.assertEqual(rust[0]["message"]["auth"]["token"], "<redacted>")
        self.assertEqual(node[::2], rust[::2])
        self.assertEqual([row["message"] for row in rust[2::2]], requests)
        for records in (node, rust):
            self.assertEqual([row["direction"] for row in records], ["request", "response"] * 2)
            hello, status = [row["message"]["message"] for row in records[1::2]]
            self.assertEqual(hello["type"], "status")
            self.assertEqual(hello["payload"]["status"], "server_info")
            self.assertEqual(status["type"], "daemon.get_status.response")
            payload = status["payload"]
            self.assertEqual(payload["requestId"], matrix._message_request_id(requests[0]))
            self.assertEqual(payload["serverId"], hello["payload"]["serverId"])
            self.assertEqual(payload["providers"], [])
            self.assertIs(payload["passwordConfigured"], False)
            self.assertEqual(payload["listen"], "127.0.0.1:<port>")
            self.assertEqual(payload["nodePath"], "<path>")

        result = matrix.compare_trace_records(node, rust)
        self.assertEqual(result["status"], "different")
        self.assertEqual([row["index"] for row in result["mismatches"]], [1, 3])
        hello_diff, status_diff = [row["changes"] for row in result["mismatches"]]
        self.assertEqual(len(hello_diff), 129)
        self.assertEqual(sum(c["status"] == "missing" and "/features/" in c["path"] for c in hello_diff), 113)
        self.assertEqual({c["path"].split("/")[-1] for c in hello_diff
                          if c["status"] == "changed" and "/features/" in c["path"]},
                         {"daemonPasswordManagement", "directorySync", "relayProtectedSecurity"})
        self.assertEqual({c["path"].removeprefix("/message/message/payload/"): c["status"] for c in status_diff}, {
            "extraListeners": "missing", "tailscale": "missing", "startedAt": "changed",
            "relay": "changed", "version": "changed",
        })

    def test_node_replay_binds_only_recorded_handshakes_to_independent_host_evidence(self):
        path = Path(__file__).resolve().parents[1] / "parity/traces/node-project.json"
        saved = matrix._read_trace(path)
        original = matrix._json_dump(saved)
        with patch.object(matrix, "_local_node_kind", return_value="container"), \
                patch.object(socket, "gethostname", return_value="test-local"):
            expected = matrix.node_replay_expected(saved, matrix.DEFAULT_UPSTREAM)
            self.assertEqual(matrix._json_dump(saved), original)
            for index in (1, 21):
                info = expected[index]["message"]["message"]["payload"]
                self.assertEqual((info["hostname"], info["machineKind"]), ("test-local", "container"))
                for field, wrong in (("hostname", "foreign"), ("machineKind", "desktop"),
                                     ("machineKind", None), ("permissions", [])):
                    changed = json.loads(matrix._json_dump(expected))
                    payload = changed[index]["message"]["message"]["payload"]
                    if wrong is None:
                        del payload[field]
                    else:
                        payload[field] = wrong
                    self.assertGreater(matrix.compare_trace_records(expected, changed)["count"], 0)
            for field in ("hostname", "machineKind"):
                altered = json.loads(original)
                altered[1]["message"]["message"]["payload"][field] = "foreign"
                with self.assertRaises(matrix.MatrixError):
                    matrix.node_replay_expected(altered, matrix.DEFAULT_UPSTREAM)
        with patch.object(matrix, "_local_node_kind", return_value=None):
            aliased = matrix._read_trace(path.with_name("node-hosts.json"))
            info = matrix.node_replay_expected(aliased, matrix.DEFAULT_UPSTREAM)[1]["message"]["message"]["payload"]
            self.assertEqual(info["hostname"], "<local-hostname>")
            self.assertNotIn("machineKind", info)
        baseline = matrix._read_trace(path.with_name("node-daemon-status.json"))
        for ip, state in ((None, "unavailable"), ("100.64.0.1", "off")):
            with patch.object(matrix, "_local_node_kind", return_value="cloud"), \
                    patch.object(matrix, "_local_node_probe", return_value=ip):
                local = matrix.node_replay_expected(baseline, matrix.DEFAULT_UPSTREAM)
                status = local[3]["message"]["message"]["payload"]["tailscale"]
                self.assertEqual(status, dict(ip=ip, state=state, address=None, disconnectsCurrentConnection=False))
                self.assertIsNone(baseline[3]["message"]["message"]["payload"]["tailscale"]["ip"])
        with tempfile.TemporaryDirectory() as tmp:
            detector = Path(tmp) / "server/dist/server/server/host-machine-kind.js"
            detector.parent.mkdir(parents=True)
            detector.write_text("throw new Error()")
            with self.assertRaises(matrix.MatrixError):
                matrix._local_node_kind(Path(tmp))

    def test_probe_node_starts_real_v021_daemon_in_private_temp_home(self):
        requests_path = Path(__file__).resolve().parents[1] / "parity" / "requests" / "daemon-status.json"
        trace = matrix.capture_node_trace(
            matrix.DEFAULT_UPSTREAM,
            json.loads(requests_path.read_text(encoding="utf-8")),
            timeout=8,
        )
        self.assertTrue(trace["complete"])
        self.assertEqual(trace["source"], "isolated-upstream-node-v0.21.0")
        self.assertEqual(trace["rpc_requests"], 1)
        baseline_path = Path(__file__).resolve().parents[1] / "parity" / "traces" / "node-daemon-status.json"
        baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
        expected = matrix.node_replay_expected(baseline["records"], matrix.DEFAULT_UPSTREAM)
        repeated = matrix.compare_trace_records(expected, trace["records"])
        self.assertEqual(repeated["status"], "match", "isolated Node status replay drift")
        responses = [record["message"]["message"] for record in trace["records"] if record["direction"] == "response"]
        self.assertEqual([message["type"] for message in responses], ["status", "daemon.get_status.response"])
        self.assertEqual(responses[-1]["payload"]["requestId"], "rp5l-status-1")
        encoded = json.dumps(trace)
        self.assertNotRegex(encoded, r'"token":\s*"[A-Za-z0-9_-]{43}"')
        self.assertNotIn("/home/ubuntu/", encoded)
        self.assertIn("127.0.0.1:<port>", encoded)

        # Never pick up another worktree's shared target implicitly. With both
        # build inputs supplied this same test exercises the two real daemons.
        binary, messages = os.getenv("PARITY_RUST_DAEMON"), os.getenv("PARITY_CARGO_MESSAGES")
        if binary or messages:
            self.assertTrue(binary and messages, "supply both Rust build inputs")
            rust = matrix.capture_rust_trace(Path(binary), Path(messages), matrix._load_json(requests_path), timeout=8)
            self.assertTrue(rust["complete"])
            self.assertEqual(rust["binary_sha256"], matrix._sha256(Path(binary)))
            self.assertEqual(rust["records"][::2], trace["records"][::2])
            self.assertEqual(rust["records"][3]["message"]["message"]["type"], "daemon.get_status.response")
            self.assertEqual(matrix._message_request_id(rust["records"][3]["message"]), "rp5l-status-1")
            self.assertNotRegex(json.dumps(rust), r"/home/ubuntu/|paseo-parity-rust-|127\.0\.0\.1:\d+")
            saved = matrix._read_trace(MODULE_PATH.parent / "traces/rust-daemon-status.json")
            self.assertEqual(matrix.compare_trace_records(saved, rust["records"])["mismatches"], [])
            paired = matrix.compare_trace_records(trace["records"], rust["records"])
            self.assertEqual([row["index"] for row in paired["mismatches"]], [1, 3])

    def test_trace_comparison_only_normalizes_documented_volatile_fields(self):
        left = [{"type": "timeline", "requestId": "a", "payload": {"seq": 3, "text": "keep me", "serverId": "node-server", "sourceId": "node-source", "pid": 100, "nodePath": "/node/runtime", "listen": "127.0.0.1:12345"}}]
        right = [{"type": "timeline", "requestId": "a", "payload": {"seq": 3, "text": "keep me", "serverId": "rust-server", "sourceId": "rust-source", "pid": 200, "nodePath": "/rust/runtime", "listen": "127.0.0.1:54321"}}]
        self.assertEqual(matrix.compare_trace_records(left, right)["status"], "match")
        right[0]["payload"]["text"] = "changed"
        result = matrix.compare_trace_records(left, right)
        self.assertEqual(result["status"], "different")
        self.assertEqual(result["mismatches"][0]["index"], 0)

    def test_trace_field_index_preserves_request_id_null_false_and_missing(self):
        left = [{"requestId": "one", "payload": {"startedAt": None, "a/b~c": [False], "empty": None}}]
        right = [{"requestId": "two", "payload": {"startedAt": "2026-01-01", "a/b~c": [0], "other": None}}]
        result = matrix.compare_trace_records(left, right)
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["mismatches"][0]["changes"], [
            {"path": "/payload/a~1b~0c/0", "status": "changed"},
            {"path": "/payload/empty", "status": "missing"},
            {"path": "/payload/other", "status": "extra"},
            {"path": "/payload/startedAt", "status": "changed"},
            {"path": "/requestId", "status": "changed"},
        ])
        self.assertEqual(matrix.compare_trace_records([{"enabled": False}], [{"enabled": 0}])["status"], "different")

    def test_trace_change_index_never_traverses_secret_dictionaries(self):
        left = [{"credentials": {"private-key-name": "sensitive"}, "token": 12345678}]
        result = matrix.compare_trace_records(left, [{"credentials": {}, "token": 42}])
        self.assertEqual(result["mismatches"][0]["changes"], [
            {"path": "/credentials", "status": "changed"}, {"path": "/token", "status": "changed"},
        ])
        self.assertNotRegex(json.dumps(result), r"private-key-name|sensitive|12345678")

    def test_trace_mismatch_redacts_credentials_without_hiding_semantic_differences(self):
        left = [{"type": "auth", "accessToken": "upstream-secret", "passwordConfigured": True, "payload": {"text": "left"}}]
        right = [{"type": "auth", "accessToken": "rust-secret", "passwordConfigured": False, "payload": {"text": "right"}}]
        result = matrix.compare_trace_records(left, right)
        encoded = json.dumps(result)
        self.assertEqual(result["status"], "different")
        self.assertEqual(result["mismatches"][0]["upstream"]["accessToken"], "<redacted>")
        self.assertEqual(result["mismatches"][0]["rust"]["accessToken"], "<redacted>")
        self.assertTrue(result["mismatches"][0]["upstream"]["passwordConfigured"])
        self.assertFalse(result["mismatches"][0]["rust"]["passwordConfigured"])
        self.assertEqual(result["mismatches"][0]["upstream"]["payload"]["text"], "left")
        self.assertNotIn("upstream-secret", encoded)
        self.assertNotIn("rust-secret", encoded)

    def test_rust_error_literals_follow_only_direct_production_code_sites(self):
        source = r'''CliError::new("AGENT_NOT_FOUND", message);
DispatchError::coded(
    "invalid_cursor", message);
Self {code: "INVALID_REQUEST", message};
json!({"code": "access_denied", "error": text});
invalid("NO_FAKE_INVALID");
DispatchError::unsupported("NOT_A_CODE");
CliError::new(code, "MESSAGE_IS_NOT_CODE");
OtherError::new("UNRELATED", message);
// CliError::new("COMMENT_ONLY", message);
/* DispatchError::coded("BLOCK_COMMENT", message); */
let example = r##"CliError::new("EXAMPLE", message)"##;
let example = "code: \"STRING_ONLY\"";
#[cfg(test)] mod tests {
    fn example() { let s = "}"; CliError::new("INLINE_TEST", s); }
}
#[cfg(test)] mod external;
#[tokio::test] async fn test_one() { CliError::new("TEST_ONLY", msg); }
CliError::new("REAL_AFTER_TESTS", message);
'''
        self.assertEqual(list(matrix._rust_error_literals(source)), [
            ("AGENT_NOT_FOUND", 1, "CliError::new"), ("invalid_cursor", 3, "DispatchError::coded"),
            ("INVALID_REQUEST", 4, "field.code"), ("access_denied", 5, "json.code"),
            ("REAL_AFTER_TESTS", 19, "CliError::new"),
        ])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "tests" / "checkout"
            base = root / "crates/paseo-cli/src"
            (base / "tests").mkdir(parents=True)
            for name in ("latest.rs", "execute_tests.rs", "tests/example.rs"):
                (base / name).write_text(source)
            self.assertEqual(matrix._rust_error_codes(root)["AGENT_NOT_FOUND"], [
                {"path": "crates/paseo-cli/src/latest.rs", "line": 1, "syntax": "CliError::new"}])

    def test_error_code_coincidence_is_not_semantic_parity_evidence(self):
        upstream = [{"code": "INVALID_REQUEST", "retryability": "terminal"}]
        rust = [{"code": "INVALID_REQUEST", "retryability": "terminal"}]
        items, repairs = matrix.compare_errors(upstream, rust)
        self.assertEqual(items[0]["status"], "unverified")
        self.assertEqual(repairs, [])

        upstream[0]["semantic_evidence"] = {"kind": "request_validation", "retry": "terminal"}
        rust[0]["semantic_evidence"] = {"kind": "request_validation", "retry": "terminal"}
        matched, _ = matrix.compare_errors(upstream, rust)
        self.assertEqual(matched[0]["status"], "match")
        rust[0]["semantic_evidence"]["retry"] = "retryable"
        changed, repairs = matrix.compare_errors(upstream, rust)
        self.assertEqual(changed[0]["status"], "changed")
        self.assertEqual(repairs[0]["subject"], "INVALID_REQUEST")

    def test_field_difference_does_not_collapse_missing_and_extra(self):
        items, repairs = matrix.compare_fields("config", {"relay.enabled": []}, {"providers.pi": []})
        self.assertEqual({item["name"]: item["status"] for item in items}, {"providers.pi": "extra", "relay.enabled": "missing"})
        self.assertEqual(repairs[0]["subject"], "relay.enabled")


class CliBehaviorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.packages = matrix._load_json(behavior.BASE / "contracts.json")["upstream"]["packages"]

    def test_reviewed_corpus_has_both_aliases_and_no_session_creation(self):
        cases = behavior.cases()
        self.assertEqual(len(cases), 56)
        self.assertEqual(len({row["id"] for row in cases}), len(cases))
        self.assertEqual({tuple(row["path"]) for row in cases}, {
            ("project", "create"), ("stop",), ("send",), ("agent", "stop"), ("agent", "send"),
            ("archive",), ("agent", "archive"),
        })
        vectors = {row["id"]: row["args"] for row in cases}
        for row in cases:
            if row["path"] == ["project", "create"]:
                self.assertIn(row["args"], ([], ["{folder}"]))
                continue
            self.assertEqual(row["target"], "home")
            if row["path"][-1] == "send":
                self.assertEqual(row["args"][:2], [behavior.ABSENT, "--no-wait"])
            if len(row["path"]) == 1:
                self.assertEqual(vectors["agent." + row["id"]], row["args"])

    def test_real_node_cli_capture_and_local_vs_endpoint_path_contract(self):
        trace = matrix._load_json(behavior.BASE / "traces/node-cli-cases.json")
        behavior.check_trace(trace, "node", self.packages)
        rows = {row["id"]: row for row in trace["records"]}
        self.assertEqual(rows["project.create:host-default"]["code"], "MISSING_PATH")
        self.assertEqual(rows["project.create:home-default"]["outcome"], "created_cwd")
        for target in ("host", "home"):
            self.assertEqual(rows[f"project.create:{target}-explicit"]["outcome"], "created_folder")
        for prefix in ("", "agent."):
            self.assertEqual(rows[prefix + "send:none"]["code"], "MISSING_PROMPT")
            self.assertEqual(rows[prefix + "stop:none"]["code"], "MISSING_ARGUMENT")
            for prompt in ("pos", "flag", "file", "blank-flag", "blank-file"):
                self.assertEqual(rows[prefix + "send:" + prompt]["outcome"], "agent_missing")
            for prompt in ("pos-flag", "pos-file", "flag-file", "pos-flag-file"):
                self.assertEqual(rows[prefix + "send:" + prompt]["code"], "CONFLICTING_PROMPT_INPUT")
            for target in ("all", "cwd", "id-all", "id-cwd", "all-cwd", "id-all-cwd"):
                self.assertEqual(rows[prefix + "stop:" + target]["outcome"], "stopped_zero")
        if os.getenv("PARITY_LIVE_NODE_CLI") == "1":
            self.assertEqual(behavior.capture(matrix.DEFAULT_UPSTREAM), trace)

    def test_real_rust_cli_capture_replays_when_build_inputs_supplied(self):
        saved = matrix._load_json(behavior.BASE / "traces/rust-cli-cases.json")
        behavior.check_trace(saved, "rust", self.packages)
        binary, messages = os.getenv("PARITY_RUST_CLI"), os.getenv("PARITY_CLI_CARGO_MESSAGES")
        if binary or messages:
            self.assertTrue(binary and messages, "supply both Rust CLI build inputs")
            trace = behavior.capture(matrix.DEFAULT_UPSTREAM, Path(binary), Path(messages))
            self.assertEqual(trace["records"], saved["records"])
            self.assertEqual(trace["source"]["server_sha256"], saved["source"]["server_sha256"])

    def test_cli_report_distinguishes_argument_outcome_from_diagnostic_only(self):
        report = behavior.report(behavior.BASE / "traces")
        self.assertEqual(matrix._json_dump(report), (behavior.BASE / "cli-report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["summary"], {"cases": 56, "match": 20, "diagnostic_only": 25,
                                             "outcome_changed": 11, "repair_groups": 6})
        self.assertEqual(report["status"], "differences")
        by_id = {item["id"].removeprefix("cli-case:"): item for item in report["items"]}
        semantic = {"project.create:home-default"}
        for prefix in ("", "agent."):
            semantic.update(prefix + arg for arg in ("stop:id-all", "stop:id-cwd", "stop:id-all-cwd",
                                                     "send:blank-flag", "send:blank-file"))
            for arg in ("stop:id-all", "stop:id-cwd", "stop:id-all-cwd"):
                case = by_id[prefix + arg]
                self.assertEqual(case["upstream"]["outcome"], "stopped_zero")
                self.assertEqual(case["rust"]["code"], "AGENT_NOT_FOUND")
            for arg in ("send:pos-flag", "send:pos-file", "send:flag-file", "send:pos-flag-file"):
                case = by_id[prefix + arg]
                self.assertEqual(case["category"], "diagnostic_only")
                self.assertEqual(case["changes"], ["exit", "format", "code"])
                self.assertEqual(case["rust"]["format"], "clap")
            self.assertEqual(by_id[prefix + "send:pos"]["changes"], ["code"])
        self.assertEqual({key for key, row in by_id.items() if row["category"] == "outcome_changed"}, semantic)
        self.assertEqual(by_id["project.create:host-default"]["category"], "diagnostic_only")
        self.assertEqual(by_id["project.create:home-default"]["rust"]["outcome"], "missing_path")
        expected = {row["id"]: row["repair_id"] for row in report["items"] if row["changes"]}
        links = [(item, action["id"]) for action in report["repairs"] for item in action["item_ids"]]
        self.assertEqual(len(links), len(expected))
        self.assertEqual(dict(links), expected)
        for action in report["repairs"]:
            self.assertTrue(all((behavior.BASE.parents[1] / path).is_file() for path in action["targets"]))
        self.assertNotRegex(json.dumps(report), r"/home/ubuntu/|paseo-parity-|127\.0\.0\.1:\d+|local-credential")

    def test_archive_distinguishes_missing_id_from_missing_agent_with_or_without_force(self):
        items = {r["id"]: r for r in behavior.report(behavior.BASE / "traces")["items"]}
        for alias in ("archive", "agent.archive"):
            for suffix, flags in (("", []), ("-force", ["--force"])):
                key = "cli-case:" + alias + ":"
                row = items[key + "no-id" + suffix]
                self.assertEqual(row["arguments"], flags)
                self.assertEqual(row["category"], "diagnostic_only")
                self.assertEqual(row["changes"], ["exit", "format"])
                self.assertEqual(row["repair_id"], "repair:cli-case:argument-error")
                for side, rc, fmt in (("upstream", 1, "commander"), ("rust", 2, "clap")):
                    self.assertEqual(row[side], dict(exit=rc, format=fmt, code=None, outcome="missing_id"))
                for variant, agent in (("absent", behavior.ABSENT), ("uuid", matrix.missing.ABSENT_UUID)):
                    row = items[key + variant + suffix]
                    self.assertEqual(row["arguments"], [agent, *flags])
                    self.assertEqual(row["category"], "match")
                    self.assertEqual(row["rust"], row["upstream"])
                    self.assertEqual(row["rust"], dict(exit=1, format="json", code="AGENT_NOT_FOUND", outcome="agent_missing"))

    def test_archive_observer_binds_usage_and_error_to_reviewed_arguments(self):
        cases = {c["id"]: c for c in behavior.cases()}
        missing, absent = cases["agent.archive:no-id-force"], cases["archive:uuid"]
        commander = "error: missing required argument 'id'\n"
        clap = ("error: the following required arguments were not provided:\n  <ID>\n\n"
                "Usage: rust-paseo agent archive --force <ID>\n\nFor more information, try '--help'.\n")
        error = json.dumps({"error": {"code": "AGENT_NOT_FOUND", "message": "Agent not found: " + absent["args"][0],
                                      "details": 'Use "paseo ls" to list available agents'}})
        for case, rc, raw, fmt in ((missing, 1, commander, "commander"), (missing, 2, clap, "clap"), (absent, 1, error, "json")):
            result = matrix.subprocess.CompletedProcess([], rc, "", raw)
            self.assertEqual(behavior.observe(case, result, Path("."))["format"], fmt)
        for case, rc, raw in ((missing, 1, error), (absent, 1, commander), (missing, 2, commander),
                              (missing, 2, clap.replace("agent ", "")), (missing, 2, clap.replace("--force ", "")),
                              (absent, 1, error.replace(absent["args"][0], behavior.ABSENT)),
                              (absent, 1, error.replace("available agents", "private-diagnostic"))):
            with self.subTest(case=case["id"], rc=rc), self.assertRaises(matrix.MatrixError) as raised:
                behavior.observe(case, matrix.subprocess.CompletedProcess([], rc, "", raw), Path("."))
            self.assertNotIn("private-diagnostic", str(raised.exception))

    def test_archive_replay_rejects_crossed_parser_and_lookup_evidence(self):
        for side, target, donor in (("node", "archive:no-id", "archive:absent"),
                                    ("rust", "archive:uuid-force", "archive:no-id-force"),
                                    ("node", "agent.archive:no-id-force", "agent.archive:no-id-force")):
            trace = matrix._load_json(behavior.BASE / f"traces/{side}-cli-cases.json")
            rust = matrix._load_json(behavior.BASE / "traces/rust-cli-cases.json")
            row = next(r for r in trace["records"] if r["id"] == target)
            row.update(next(r for r in rust["records"] if r["id"] == donor), id=target)
            with self.assertRaises(matrix.MatrixError):
                behavior.check_trace(trace, side, self.packages)

    def test_cli_cannot_use_daemon_artifact_or_missing_build_identity(self):
        saved = matrix._load_json(behavior.BASE / "traces/rust-cli-cases.json")
        for key in ("source_revision", "cli_sha256"):
            with self.subTest(key=key), self.assertRaises(matrix.MatrixError):
                behavior.check_trace({**saved, "source": {**saved["source"], key: None}}, "rust", self.packages)
        with tempfile.TemporaryDirectory() as temp:
            binary = Path(temp) / "rust-paseo"
            binary.write_text("#!/bin/sh\\nexit 1\\n", encoding="utf-8")
            binary.chmod(0o700)
            crate = behavior.BASE.parents[1] / "crates/paseo-daemon"
            artifact = {"reason": "compiler-artifact", "executable": str(binary),
                        "manifest_path": str(crate / "Cargo.toml"),
                        "target": {"kind": ["bin"], "name": "paseo-daemon", "src_path": str(crate / "src/main.rs")}}
            log = Path(temp) / "build.jsonl"
            log.write_text(json.dumps(artifact) + "\n" + json.dumps({"reason": "build-finished", "success": True}))
            with self.assertRaisesRegex(matrix.MatrixError, "rust-paseo"):
                matrix._verify_rust_build(binary, log, behavior.BASE.parents[1], cli=True)

    def test_cli_replay_refuses_wrong_source_incomplete_or_unreviewed_evidence(self):
        for change in (lambda t: t["source"].update(side="rust"), lambda t: t["source"].update(vector_sha256="0" * 64),
                       lambda t: t["source"].update(server_sha256="0" * 64), lambda t: t["records"].reverse(),
                       lambda t: t["records"].pop(), lambda t: t["records"][0].update(exit=False),
                       lambda t: t["records"][0].update(stderr="private"),
                       lambda t: t["records"][0].update(outcome="agent_missing"),
                       lambda t: t["records"][2].update(code="UNKNOWN")):
            trace = matrix._load_json(behavior.BASE / "traces/node-cli-cases.json")
            change(trace)
            with self.assertRaises(matrix.MatrixError):
                behavior.check_trace(trace, "node", self.packages)

    def test_cli_unrelated_failure_is_not_a_parser_pass_or_diagnostic_leak(self):
        case = next(c for c in behavior.cases() if c["id"] == "send:pos")
        for code in ("DAEMON_UNREACHABLE", "SEND_FAILED", "MISSING_PATH"):
            raw = json.dumps({"error": {"code": code, "message": "private-diagnostic"}})
            result = matrix.subprocess.CompletedProcess([], 1, "", raw)
            with self.assertRaises(matrix.MatrixError) as raised:
                behavior.observe(case, result, Path("."))
            self.assertNotIn("private-diagnostic", str(raised.exception))


class RpcBehaviorTests(unittest.TestCase):
    base = MODULE_PATH.parent

    def test_empty_home_vector_replays_real_daemons(self):
        self._replay_fixed_suite("empty-home")

    def test_empty_host_vector_replays_real_daemons(self):
        self._replay_fixed_suite(matrix.hosts.SUITE)

    def test_no_source_usage_vector_replays_real_daemons(self):
        self._replay_fixed_suite(matrix.usage.SUITE)

    def test_script_list_vector_replays_real_daemons(self):
        self._replay_fixed_suite(matrix.scripts.SUITE)

    def test_empty_terminal_vectors_replay_real_daemons(self):
        for suite in matrix.terminals.VECTORS:
            with self.subTest(suite=suite):
                self._replay_fixed_suite(suite)

    def test_missing_agent_vector_replays_real_daemons(self):
        self._replay_fixed_suite(matrix.missing.SUITE)

    def test_config_vector_replays_real_daemons(self):
        self._replay_fixed_suite("config")

    def test_preseeded_project_vector_replays_real_daemons(self):
        self._replay_fixed_suite("project-edit")

    def test_closed_history_vector_replays_real_daemons(self):
        self._replay_fixed_suite("timeline")

    def test_closed_directory_vector_replays_real_daemons(self):
        self._replay_fixed_suite("directory")

    def test_background_capability_vector_replays_real_daemons(self):
        self._replay_fixed_suite("directory-capable")

    def _replay_fixed_suite(self, suite):
        requests = matrix._load_json(self.base / f"requests/{suite}.json")
        binary, messages = os.getenv("PARITY_RUST_DAEMON"), os.getenv("PARITY_CARGO_MESSAGES")
        captures = {"node": matrix.capture_node_trace(matrix.DEFAULT_UPSTREAM, requests, timeout=8)}
        if binary or messages:
            self.assertTrue(binary and messages, "supply both Rust build inputs")
            captures["rust"] = matrix.capture_rust_trace(Path(binary), Path(messages), requests, timeout=8)
        for side, capture in captures.items():
            with self.subTest(side=side):
                matrix._check_rpc_capture(capture, requests, side)
                saved = matrix._read_trace(self.base / f"traces/{side}-{suite}.json")
                if side == "node":
                    saved = matrix.node_replay_expected(saved, matrix.DEFAULT_UPSTREAM)
                self.assertEqual(matrix.compare_trace_records(saved[:2], capture["records"][:2])["count"], 0)
                # All project paths, IDs and transient file times are already aliased.
                if matrix._json_dump(saved[2:]) != matrix._json_dump(capture["records"][2:]):
                    # Identify intermittent drift without logging response values or temporary paths.
                    drift = {}
                    for index, request in enumerate(requests, 1):
                        span = slice(index * 2, index * 2 + 2)
                        before, after = saved[span], capture["records"][span]
                        if matrix._json_dump(before) != matrix._json_dump(after):
                            drift[request["message"]["requestId"]] = len(list(matrix._trace_changes(before, after)))
                    self.fail(f"{suite} recording changed; review request IDs and field counts: {drift}")
                self.assertNotRegex(json.dumps(capture), r"/home/ubuntu/|paseo-parity-|127\.0\.0\.1:\d+")

    def test_rpc_report_is_reproducible_and_repairs_are_scoped_to_samples(self):
        report = matrix.build_rpc_report(self.base / "traces")
        self.assertEqual(matrix._json_dump(report), (self.base / "rpc-report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["summary"], {"methods": 53, "requests": 291, "changed": 168, "unsupported": 50, "match": 73})
        self.assertEqual(report["status"], "differences")
        self.assertEqual([suite["handshake_changes"] for suite in report["suites"]], [129] * 16)
        # Seeded directory, Host, terminal, script and missing-Agent evidence is checked separately.
        cases = {row["request_id"]: row for row in report["items"]
                 if row["suite"] not in (*matrix.directory.VECTORS, matrix.workspace.SUITE, matrix.labels.SUITE,
                                         matrix.missing.SUITE, matrix.hosts.SUITE, matrix.scripts.SUITE, matrix.usage.SUITE,
                                         *matrix.terminals.VECTORS)}
        self.assertEqual({name for name, row in cases.items() if row["status"] == "changed"}, {
            "rp5l-status-1", "agent-blank", "queue-missing", "timeline-tail", "timeline-after", "timeline-before",
            "config-initial", "config-enabled", "config-reload", "config-reloaded", "config-restored",
            "project-config-missing", "project-config-write-missing",
            "project-add", "project-list-added", "project-write-new", "project-read-saved",
            "project-conflict-null", "project-conflict-stale", "project-read-retained",
            "project-list-restarted", "project-read-restarted",
            "edit-add", "edit-read-seed", "edit-stale", "edit-read-retained", "edit-retry", "edit-read-final",
            "history-tail", "history-before", "history-after", "history-before-first", "history-after-last",
            "history-all", "history-span", "history-turn", "history-stale", "history-future", "history-inside-span",
            "history-canonical",
        })
        self.assertEqual({name for name, row in cases.items() if row["status"] == "unsupported"}, {
            "config-enable", "config-restore", "history-search-merged", "history-search-roles", "history-search-cursor",
            "history-search-empty", "history-prompts",
        })
        self.assertEqual(cases["agent-missing"]["upstream"]["error_fields"], {"error": None})
        self.assertEqual(cases["agent-blank"]["rust"]["error_fields"], {"error": None})
        self.assertEqual(cases["agent-blank"]["upstream"]["error_fields"], {"error": "Agent identifier cannot be empty"})
        self.assertEqual(cases["workspace-blank"]["rust"]["error_fields"], {"error": "workspaceId is required"})
        self.assertEqual(cases["queue-missing"]["changes"], [{"path": "/message/message/payload/error", "status": "changed"}])
        self.assertEqual(cases["rp5l-status-1"]["rust"]["error_fields"], {})
        changed = {item["id"]: item for item in report["items"] if item["changes"]}
        self.assertEqual(len(report["repairs"]), len(changed))
        self.assertEqual({repair["item_id"] for repair in report["repairs"]}, set(changed))
        for repair in report["repairs"]:
            row = changed[repair["item_id"]]
            self.assertEqual(repair["id"], "repair:" + row["id"])
            self.assertEqual(repair["severity"], row["severity"])
            self.assertTrue(all((self.base.parents[1] / path).is_file() for path in repair["targets"]))

    def test_config_readback_events_and_missing_project_errors_are_distinct(self):
        report = matrix.build_rpc_report(self.base / "traces")
        cases = {row["request_id"]: row for row in report["items"] if row["suite"] == "config"}
        self.assertEqual(len(cases), 9)
        key = "autoArchiveAfterMerge"
        for step, enabled in (("initial", False), ("enabled", True), ("reloaded", True), ("restored", False)):
            row = cases["config-" + step]
            self.assertIs(row["upstream"]["config"][key], enabled)
            self.assertIs(row["rust"]["config"][key], False)
            self.assertEqual(any(c["path"].endswith("/" + key) for c in row["changes"]), enabled)
        for step, enabled in (("enable", True), ("reload", True), ("restore", False)):
            row = cases["config-" + step]
            self.assertEqual(row["upstream"]["events_before"],
                             [{"status": "daemon_config_changed", "config": {key: enabled}}])
            self.assertEqual(row["rust"]["events_before"], [])
            self.assertIn({"path": "/events_before/0", "status": "missing"}, row["changes"])
            if step != "reload":
                self.assertIs(row["upstream"]["config"][key], enabled)
                self.assertEqual(row["rust"]["error_fields"]["code"], "UNSUPPORTED_REQUEST")
        for name in ("project-config-missing", "project-config-write-missing"):
            self.assertIs(cases[name]["upstream"]["ok"], False)
            self.assertEqual(cases[name]["upstream"]["error_fields"], {"error": {"code": "project_not_found"}})
        self.assertIs(cases["project-config-missing"]["rust"]["ok"], True)
        self.assertEqual(cases["project-config-write-missing"]["rust"]["error_fields"]["code"], "INVALID_REQUEST")

    def test_only_reviewed_config_events_are_allowed_and_reply_id_remains_required(self):
        requests = matrix._load_json(self.base / "requests/config.json")
        path = self.base / "traces/node-config.json"
        mutations = {
            "events missing": lambda r: r[5].pop("events_before"),
            "unrelated": lambda r: r[5]["events_before"][0]["message"]["payload"].update(status="server_info"),
            "correlated": lambda r: r[5]["events_before"][0]["message"].update(requestId="config-enable"),
            "not config": lambda r: r[5]["events_before"][0]["message"]["payload"].update(config=None),
            "extra events": lambda r: r[5].update(events_before=r[5]["events_before"] * 5),
            "unexpected": lambda r: r[3].update(events_before=r[5]["events_before"]),
        }
        for reason, mutate in mutations.items():
            with self.subTest(reason=reason):
                capture = matrix._load_json(path)
                mutate(capture["records"])
                with self.assertRaises(matrix.MatrixError):
                    matrix._check_rpc_capture(capture, requests, "node")

        def frame(value):
            data = json.dumps(value, separators=(",", ":")).encode()
            self.assertLess(len(data), 126)
            return bytes((0x81, len(data))) + data

        event = frame({"type": "session", "message": {"type": "status", "payload": {
            "config": {}, "status": "daemon_config_changed"}}})
        reply = frame({"requestId": "config-enable"})
        wrong_status = frame({"type": "session", "message": {"type": "status", "payload": {
            "requestId": "config-enable", "status": "server_info"}}})
        for frames, enabled, reason in ((event + reply, False, "requestId"), (event * 5 + reply, True, "too many"),
                                        (wrong_status + reply, True, "unexpected status"),
                                        (event + frame({"requestId": "other"}), True, "requestId")):
            with self.assertRaisesRegex(matrix.MatrixError, reason):
                matrix._read_ws_exchange(io.BytesIO(frames), object(), "config-enable", enabled)

    def test_config_vector_restricts_patch_and_project_paths_and_omits_private_values(self):
        requests = matrix._load_json(self.base / "requests/config.json")
        for index, fields in ((1, {"config": {"autoArchiveAfterMerge": 1}}),
                              (1, {"config": {"relay": {"enabled": True}}}),
                              (7, {"repoRoot": "../outside"}), (8, {"repoRoot": "/outside"}),
                              (8, {"config": {"scripts": {}}}), (8, {"expectedRevision": {}})):
            with self.subTest(index=index, fields=fields), self.assertRaises(matrix.MatrixError):
                matrix._validate_rpc_vector([{"type": "session", "message": {**requests[index]["message"], **fields}}], 5)
        payload = {"config": {"envOverrides": {"private-name": "private-value"}, "autoArchiveAfterMerge": False},
                   "error": {"code": "project_not_found", "details": "private-value"}}
        record = {"message": {"message": {"type": "get_daemon_config_response", "payload": payload}}}
        self.assertNotIn("private-", json.dumps(matrix._rpc_observation(record)))
        self.assertNotIn("private-", json.dumps(matrix._redact_trace_value(payload["config"])))
        self.assertNotIn("private-", json.dumps(list(matrix._trace_changes(payload["config"], {"envOverrides": {}}))))

    def test_missing_history_distinguishes_null_cursors_typed_error_and_rpc_error(self):
        for side in ("node", "rust"):
            rows = matrix._read_trace(self.base / f"traces/{side}-empty-home.json")
            messages = {row["message"]["message"]["payload"]["requestId"]: row["message"]["message"] for row in rows[3::2]}
            for case in ("child-tail", "child-after", "timeline-tail", "timeline-after", "timeline-before"):
                message = messages[case]
                payload = message["payload"]
                self.assertNotIn("retryable", payload)
                if case.startswith("timeline") and side == "rust":
                    self.assertEqual(message["type"], "rpc_error")
                    self.assertEqual(payload["code"], "NOT_FOUND")
                    self.assertEqual(payload["requestType"], "fetch_agent_timeline_request")
                    self.assertNotIn("window", payload)
                    continue
                self.assertNotIn("code", payload)
                self.assertEqual(payload["direction"], case.split("-")[1])
                self.assertEqual(payload["window"], {"minSeq": 0, "maxSeq": 0, "nextSeq": 0})
                self.assertEqual(payload["epoch"], "")
                for flag in ("hasOlder", "hasNewer", "reset", "staleCursor", "gap"):
                    self.assertIs(payload[flag], False)
                if case.startswith("child"):
                    self.assertEqual(payload["rows"], [])
                    self.assertNotIn("startCursor", payload)
                else:
                    self.assertEqual(message["type"], "fetch_agent_timeline_response")
                    self.assertEqual(payload["entries"], [])
                    self.assertIsNone(payload["startCursor"])
                    self.assertIsNone(payload["endCursor"])
                    self.assertEqual(payload["projection"], "projected")
                    self.assertEqual("mergeWindow" in payload, case == "timeline-before")

    def test_rpc_evidence_rejects_incomplete_forged_or_misaligned_samples(self):
        requests = matrix._load_json(self.base / "requests/empty-home.json")
        path = self.base / "traces/rust-empty-home.json"
        mutations = {
            "wrong source": lambda t: t.update(source="isolated-upstream-node-v0.21.0"),
            "incomplete": lambda t: t.update(complete=False),
            "hash absent": lambda t: t.pop("binary_sha256"),
            "bad count": lambda t: t.update(rpc_requests=10),
            "missing reply": lambda t: t["records"].pop(),
            "unredacted hello": lambda t: t["records"][0]["message"]["auth"].update(token="private-test"),
            "not server_info": lambda t: t["records"][1]["message"]["message"].update(type="event"),
            "request drift": lambda t: t["records"][2]["message"]["message"].update(agentId="wrong"),
            "wrong direction": lambda t: t["records"][3].update(direction="request"),
            "unrelated event": lambda t: t["records"][3]["message"]["message"].update(type="event"),
            "bad id": lambda t: t["records"][3]["message"]["message"]["payload"].update(requestId="other"),
            "bad method": lambda t: t["records"][-1]["message"]["message"]["payload"].update(requestType="other"),
        }
        for reason, mutate in mutations.items():
            with self.subTest(reason=reason):
                trace = matrix._load_json(path)
                mutate(trace)
                with self.assertRaises(matrix.MatrixError) as raised:
                    matrix._check_rpc_capture(trace, requests, "rust")
                self.assertNotIn("private-test", str(raised.exception))

    def test_observed_retry_flags_are_not_guessed_and_private_diagnostics_are_omitted(self):
        message = {"type": "rpc_error", "payload": {"error": "private-test", "code": "NOT_FOUND"}}
        record = {"message": {"message": message}}
        fields = matrix._rpc_observation(record)["error_fields"]
        self.assertEqual(fields, {"error": "<redacted>", "code": "NOT_FOUND"})
        message["payload"].update(retryable=False, retryAfterMs=0)
        fields = matrix._rpc_observation(record)["error_fields"]
        self.assertIs(fields["retryable"], False)
        self.assertEqual(fields["retryAfterMs"], 0)


class CoverageReportTests(unittest.TestCase):
    base = MODULE_PATH.parent

    @classmethod
    def setUpClass(cls):
        cls.result = coverage.build()

    def test_all_inventory_rows_and_behavior_samples_are_accounted_for_once(self):
        self.assertEqual(matrix._json_dump(self.result), (self.base / "coverage-report.json").read_text())
        self.assertEqual(self.result["summary"], {
            "ws_request": {"inventory": 242, "sampled": 53, "unsampled": 189, "samples": 291, "static_oos": 45},
            "cli_leaf": {"inventory": 115, "sampled": 30, "unsampled": 85, "samples": 417, "static_oos": 40},
            "cli_group": {"inventory": 16, "sampled": 0, "unsampled": 16, "samples": 0, "static_oos": 6},
        })
        rows = self.result["interfaces"]
        self.assertEqual(len(rows), 373)
        self.assertEqual(rows["ws:agent_permission_request"]["session_union"], "SessionOutboundMessageSchema")
        self.assertFalse(rows["ws:hosts.route.frame.request"]["top_level_request_id"])
        self.assertTrue(rows["ws:hosts.list.request"]["top_level_request_id"])
        self.assertEqual(rows["cli:host.update"]["static_status"], "changed")
        self.assertEqual(rows["cli:daemon.config.get"]["static_status"], "missing")
        ids = [sample for row in rows.values() for sample in row["sample_ids"]]
        cases = [r["id"] for source in ("rpc-report.json", "cli-report.json", *coverage.PAIRED_CLI)
                 for r in matrix._load_json(self.base / source)["items"]]
        self.assertCountEqual(ids, cases)
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(self.result["unsampled_critical"], ["ws:agent.create.request",
                                                            "ws:hub.execution.agent.create.request",
                                                            "ws:hub.management.daemon.get_status.request"])
        self.assertEqual(rows["ws:send_agent_message_request"]["sample_results"], {"changed": 11})
        self.assertEqual(rows["ws:close_items_request"]["sample_results"], {"changed": 2, "match": 1})
        self.assertEqual(rows["ws:delete_agent_request"]["sample_results"], {"unsupported": 3})
        self.assertNotIn("ws:fetch_agents_request", self.result["unsampled_critical"])
        self.assertEqual(rows["ws:fetch_workspaces_request"]["sample_results"], {"changed": 11, "match": 4})
        self.assertEqual(rows["ws:workspace.archive.list.request"]["sample_results"], {"match": 3})
        self.assertEqual(rows["ws:workspace.label.list.request"]["sample_results"], {"changed": 17})
        self.assertEqual(rows["ws:workspace.label.update.request"]["sample_results"], {"changed": 3, "unsupported": 3})
        self.assertEqual(rows["ws:subscription.release.request"]["sample_results"], {"match": 2})
        self.assertEqual(rows["ws:fetch_agents_request"]["sample_results"], {"changed": 24, "match": 3})
        self.assertEqual(rows["ws:fetch_agent_history_request"]["sample_results"], {"changed": 1, "unsupported": 13})
        self.assertNotIn("ws:fetch_agent_timeline_request", self.result["unsampled_critical"])
        self.assertEqual(rows["cli:logs"]["static_status"], "match")
        for prefix in ("", "agent."):
            archive = rows["cli:" + prefix + "archive"]
            self.assertEqual(archive["sample_results"], {"match": 12, "diagnostic_only": 2, "outcome_changed": 12})
            self.assertEqual(archive["direct_rpc_comparisons"], {
                f"cli-case:{prefix}archive:{variant}{force}": "rpc:agent-missing:archive" + suffix
                for variant, suffix in (("absent", ""), ("uuid", "-uuid")) for force in ("", "-force")})
            self.assertEqual(rows["cli:" + prefix + "logs"]["sample_results"],
                             {"match": 21, "diagnostic_changed": 2, "parse_changed": 2})
            self.assertEqual(rows["cli:" + prefix + "inspect"]["sample_results"], {"match": 5, "parse_changed": 1})
        for path in ("status", "daemon.status"):
            self.assertEqual(rows["cli:" + path]["sample_results"], {"fields_changed": 10, "diagnostic_only": 2})
        self.assertEqual(rows["cli:host.ls"]["sample_results"], {"match": 8, "diagnostic_only": 2})
        self.assertEqual(rows["ws:daemon.get_status.request"]["sample_ids"], ["rpc:daemon-status:rp5l-status-1"])
        self.assertNotIn("sample_results", rows["cli:run"])
        self.assertEqual(rows["cli:agent"]["kind"], "cli_group")
        for path in ("ls", "agent.ls"):
            row = rows["cli:" + path]
            self.assertEqual(row["sample_results"], {"match": 3, "fields_changed": 4, "members_changed": 5})
            self.assertEqual(len(row["behavior_repair_ids"]), 2)
            self.assertEqual(row["sample_field_differences"], dict.fromkeys(
                ("archivedAt", "createdAt", "lastUserMessageAt", "updatedAt", "waitingOn"), 9))
        self.assertEqual(rows["cli:workspace.ls"]["sample_field_differences"], {"status": 5})
        self.assertEqual(rows["cli:workspace.ls"]["sample_results"], {"match": 3, "fields_changed": 5})
        self.assertEqual(rows["cli:project.ls"]["sample_results"], {"match": 8})
        self.assertEqual(rows["cli:stop"]["sample_results"], {"diagnostic_only": 1, "match": 4, "outcome_changed": 3})
        self.assertEqual(rows["ws:fetch_agent_timeline_request"]["sample_results"], {"changed": 15})
        self.assertEqual(len(rows["ws:fetch_agent_timeline_request"]["behavior_repair_ids"]), 15)

    def test_gaps_exclude_oos_before_direction_and_do_not_promote_help_matches(self):
        breakdown = self.result["unsampled_breakdown"]
        self.assertEqual(breakdown, {
            "ws_request": {"static_oos": 45, "server_to_client": 1, "no_request_id": 8, "correlated_client": 135},
            "cli_leaf": {"static_oos": 40, "in_scope": 45},
            "cli_group": {"static_oos": 6, "in_scope": 10},
        })
        for kind, counts in breakdown.items():
            self.assertEqual(sum(counts.values()), self.result["summary"][kind]["unsampled"])
        rows = self.result["interfaces"]
        self.assertEqual(coverage._unsampled_class(rows["ws:browser.automation.execute.request"]), "static_oos")
        self.assertEqual(coverage._unsampled_class(rows["ws:agent_permission_request"]), "server_to_client")
        self.assertEqual(coverage._unsampled_class(rows["ws:hosts.route.frame.request"]), "no_request_id")
        self.assertEqual(coverage._unsampled_class(rows["ws:agent.create.request"]), "correlated_client")
        differences = self.result["static_cli_matches_with_differences"]
        self.assertIn("cli:host.ls", differences)
        self.assertIn("cli:host.add", differences)
        self.assertNotIn("cli:host.update", differences)  # Already changed in static help.
        self.assertNotIn("cli:project.ls", differences)  # All sampled cases matched.
        self.assertNotIn("cli:run", differences)  # No behavioral evidence.
        self.assertEqual(differences, sorted(key for key, row in rows.items()
                         if row["kind"] == "cli_leaf" and row["static_status"] == "match"
                         and set(row.get("sample_results", {})) - {"match"}))

    def test_usage_oracle_links_are_ordered_and_do_not_count_as_rpc_samples(self):
        links = {}
        witnesses = {}
        commands = coverage.usage_oracle()
        coverage._usage_references(witnesses, commands, matrix._load_json(self.base / "rpc-report.json"))
        for key, count in (("cli:usage", 12), ("cli:usage.ls", 22), ("cli:usage.inspect", 10)):
            refs = witnesses[key]["usage_rpc_comparisons"]
            self.assertEqual(len(refs), count)
            links.update(refs)
        self.assertEqual(len(self.result["interfaces"]["ws:usage.list_reports.request"]["sample_ids"]), 15)
        self.assertEqual(sum(map(len, links.values())), 54)
        self.assertEqual({ref for refs in links.values() for ref in refs}, {
            "rpc:usage:" + suffix for suffix in ("default", "agent", "agent-other", "agent-blank",
                                                 "report", "report-other", "report-blank")})
        for target in ("home", "host"):
            self.assertEqual(links[f"cli-case:usage:{target}-default"], ["rpc:usage:default"])
            self.assertEqual(links[f"cli-case:usage.ls:{target}-override-blank"], ["rpc:usage:agent-blank"])
            prefix = f"cli-case:usage.inspect:{target}-"
            for variant, suffix in (("separator", "report-other"), ("extra", "report"), ("blank", "report-blank")):
                self.assertEqual(links[prefix + variant], ["rpc:usage:default", "rpc:usage:" + suffix])
            for name in ("parent", "after", "missing-report", "missing-agent"):
                self.assertNotIn(prefix + name, links)

    def test_script_cli_links_only_listed_workspaces_not_searches_or_controls(self):
        rows = self.result["interfaces"]
        cli = rows["cli:script.ls"]
        self.assertEqual(cli["sample_results"], {"unsupported": 50})
        self.assertEqual(rows["ws:workspace.script.list.request"]["sample_results"], {"match": 4, "changed": 3})
        self.assertEqual(len(rows["ws:fetch_workspaces_request"]["sample_ids"]), 15)
        links = cli["script_rpc_comparisons"]
        self.assertEqual(len(links), 30)
        self.assertNotIn("rpc:scripts:after", links.values())
        for target in ("home", "host"):
            prefix = "cli-case:script.ls:" + target + "-"
            for name in ("default", "missing-id", "background-cwd", "archived-cwd"):
                self.assertNotIn(prefix + name, links)
            for name, direct in (("configured-cwd", "configured"), ("normalized", "configured"), ("cwd-id", "empty"),
                                 ("absent-id-cwd", "absent"), ("archived-id", "archived"), ("background-id", "background")):
                self.assertEqual(links[prefix + name], "rpc:scripts:" + direct)
        for key in ("cli:script.start", "cli:script.stop", "ws:workspace.script.start.request"):
            self.assertEqual(rows[key]["sample_ids"], [])

    def test_script_links_require_exact_seed_selection_projection_and_error_mapping(self):
        for mutate in (lambda cli, rpc: cli["seed"].update(config="A2"),
                       lambda cli, rpc: cli["items"][0]["upstream"]["inbound"].clear(),
                       lambda cli, rpc: rpc["configured"]["request_fields"].update(workspaceId="A2"),
                       lambda cli, rpc: rpc["configured"]["upstream"]["scripts"].reverse(),
                       lambda cli, rpc: rpc["absent"]["upstream"]["error_fields"].update(error="other")):
            reports = self.behavior_reports()
            direct = {r["request_id"]: r for r in reports["rpc-report.json"]["items"] if r["suite"] == "scripts"}
            mutate(reports["cli-scripts-report.json"], direct)
            with self.assertRaisesRegex(matrix.MatrixError, "script"):
                coverage._index_samples(self.fresh_rows(), reports)

    def test_terminal_cli_queries_link_existing_rpc_examples_without_counting_capture(self):
        rows = self.result["interfaces"]
        listing = rows["cli:terminal.ls"]
        capture = rows["cli:terminal.capture"]
        self.assertEqual(listing["sample_results"], {"unsupported": 32})
        self.assertEqual(capture["sample_results"], {"unsupported": 24})
        self.assertEqual(len(listing["list_rpc_comparisons"]), 18)
        self.assertEqual(len(capture["list_rpc_comparisons"]), 18)
        self.assertEqual(set(capture["list_rpc_comparisons"].values()), {"rpc:terminals:list-all"})
        self.assertEqual(capture["capture_rpc_contrasts"], {
            f"cli-case:terminal.capture:{t}-absent": "rpc:terminals:capture-default" for t in ("home", "host")})
        for target in ("home", "host"):
            prefix = "cli-case:terminal.ls:" + target + "-"
            for variant in ("default", "empty-workspace", "empty-workspace-cwd", "conflict-cwd"):
                self.assertNotIn(prefix + variant, listing["list_rpc_comparisons"])
            refs = listing["list_rpc_comparisons"]
            self.assertEqual(refs[prefix + "blank"], "rpc:terminals:list-blank")
            self.assertEqual(refs[prefix + "cwd-workspace"], "rpc:terminals:list-workspace")
        self.assertEqual(len(rows["ws:list_terminals_request"]["sample_ids"]), 18)
        self.assertEqual(len(rows["ws:capture_terminal_request"]["sample_ids"]), 8)

    def test_terminal_references_reject_false_filters_and_wrong_direct_terminal(self):
        for name, updates in (("capture-default", {"terminalId": "foreign"}), ("list-blank", {"cwd": None})):
            reports = self.behavior_reports()
            rpc = next(r for r in reports["rpc-report.json"]["items"] if r["id"] == "rpc:terminals:" + name)
            rpc["request_fields"] = updates
            with self.assertRaisesRegex(matrix.MatrixError, "direct terminal"):
                coverage._index_samples(self.fresh_rows(), reports)
        reports = self.behavior_reports()
        reports["cli-terminals-report.json"]["items"][0]["upstream"]["inbound"] = []
        with self.assertRaisesRegex(matrix.MatrixError, "reviewed filters"):
            coverage._index_samples(self.fresh_rows(), reports)

    def test_host_cli_controls_and_internal_list_calls_are_not_primary_samples(self):
        rows = self.result["interfaces"]
        self.assertEqual(rows["cli:host.update"]["sample_results"], {"diagnostic_only": 8, "outcome_changed": 10})
        self.assertEqual(rows["cli:host.add"]["sample_results"], {"diagnostic_only": 4, "outcome_changed": 2})
        for verb in ("inspect", "enable", "disable", "rm"):
            self.assertEqual(rows["cli:host." + verb]["sample_results"], {"diagnostic_only": 4})
        self.assertEqual(len(rows["cli:host.ls"]["sample_ids"]), 10)
        self.assertEqual(len(rows["ws:hosts.list.request"]["sample_ids"]), 6)
        unknown = self.result["observed_codes"]["host_unknown"]
        self.assertEqual(unknown["static_status"], "unverified")
        self.assertEqual(len(unknown["rust"]["cli.code"]), 12)
        self.assertEqual(set(unknown["upstream"]["cli.code"]) - set(unknown["rust"]["cli.code"]), {
            f"cli-case:host.update:{target}-{variant}" for target in ("home", "host")
            for variant in ("no-equals", "empty-key", "space-key", "second-bad")})

    def test_local_config_cli_controls_are_not_commands_or_rpc_requests(self):
        rows = self.result["interfaces"]
        self.assertEqual(rows["cli:daemon.config"]["sample_ids"], [])
        for verb, count in (("get", 12), ("set", 17), ("unset", 10)):
            row = rows["cli:daemon.config." + verb]
            self.assertEqual(row["static_status"], "missing")
            self.assertEqual(row["sample_results"], {"unsupported": count})
            self.assertIn("repair:cli-config:paths", row["behavior_repair_ids"])
        self.assertEqual(len(rows["ws:get_daemon_config_request"]["sample_ids"]), 4)
        self.assertEqual(len(rows["ws:set_daemon_config_request"]["sample_ids"]), 2)
        self.assertEqual(len(rows["ws:daemon.config.reload.request"]["sample_ids"]), 1)
        code = self.result["observed_codes"]["UNKNOWN_ERROR"]
        self.assertEqual(code["static_status"], "missing")
        self.assertEqual(code["rust"], {})
        self.assertEqual(code["paired_samples_by_field"], {})
        self.assertCountEqual(code["upstream"]["cli.code"], [
            f"cli-case:daemon.config.{verb}:{variant}" for verb in ("get", "set", "unset")
            for variant in ("unknown", "invalid")] + [f"cli-case:daemon.config.set:{variant}"
            for variant in ("wrong-boolean", "wrong-string", "zero", "extra")])

    def test_observed_codes_keep_origin_even_when_missing_from_the_static_scan(self):
        codes = self.result["observed_codes"]
        self.assertEqual(len(codes), 27)
        for code, total in (("WORKSPACE_NOT_FOUND", 16), ("WORKSPACE_SCRIPT_LIST_FAILED", 4)):
            self.assertEqual(len(codes[code]["upstream"]["cli.code"]), total)
            self.assertEqual(codes[code]["rust"], {})
            self.assertEqual(codes[code]["paired_samples_by_field"], {})
            self.assertNotIn("payload.code", codes[code]["upstream"])
        terminal = codes["TERMINAL_NOT_FOUND"]
        self.assertEqual(terminal["static_status"], "missing")
        self.assertEqual(terminal["rust"], {})
        self.assertEqual(terminal["paired_samples_by_field"], {})
        self.assertEqual(len(terminal["upstream"]["cli.code"]), 18)
        self.assertNotIn("INVALID_LINE_NUMBER", codes)
        self.assertEqual(len(codes["AGENT_ALREADY_ARCHIVED"]["upstream"]["cli.code"]), 24)
        self.assertEqual(codes["AGENT_ALREADY_ARCHIVED"]["rust"], {})
        self.assertEqual(codes["AGENT_ALREADY_ARCHIVED"]["static_status"], "missing")
        self.assertEqual(codes["handler_error"]["upstream"]["payload.code"],
                         ["rpc:agent-missing:archive", "rpc:agent-missing:archive-uuid"])
        self.assertEqual(codes["agent_refresh_failed"]["upstream"]["payload.code"], ["rpc:agent-missing:refresh"])
        self.assertEqual(codes["label_name_empty"]["upstream"]["payload.code"],
                         ["rpc:labels:count-blank", "rpc:labels:blank", "rpc:labels:empty-name"])
        self.assertEqual(len(codes["invalid_cursor"]["rust"]["payload.code"]), 7)
        self.assertEqual(len(codes["invalid_cursor"]["upstream"]["payload.code"]), 8)
        self.assertEqual(len(codes["ENOENT"]["upstream"]["cli.code"]), 2)
        self.assertNotIn("static_id", codes["ENOENT"])
        self.assertEqual(codes["AGENT_NOT_FOUND"]["static_status"], "unverified")
        self.assertEqual(codes["AGENT_NOT_FOUND"]["rust_literal_sources"], [
            {"path": "crates/paseo-cli/src/execute.rs", "line": 335, "syntax": "CliError::new"}])
        self.assertEqual(codes["invalid_cursor"]["static_status"], "unverified")
        self.assertEqual([s["line"] for s in codes["invalid_cursor"]["upstream_throw_sites"]], [4896, 5021, 5142])
        self.assertEqual([s["syntax"] for s in codes["invalid_cursor"]["rust_literal_sources"]],
                         ["DispatchError::coded"] * 2)
        self.assertNotIn("rust_literal_sources", codes["ENOENT"])
        self.assertEqual(len(codes["AGENT_NOT_FOUND"]["rust"]["cli.code"]), 26)
        self.assertEqual(len(codes["UNSUPPORTED_REQUEST"]["rust"]["payload.code"]), 59)
        self.assertEqual(len(codes["stale_project_config"]["upstream"]["payload.error.code"]), 3)
        self.assertEqual(self.result["rpc_retry_fields"], [])
        retry = []
        coverage._observed_codes({"id": "case", "upstream": {"error_fields": {"retryable": False, "retryAfterMs": 0}},
                                  "rust": {"error_fields": {"retryable": None}}}, True, {}, retry)
        self.assertEqual(matrix._json_dump(retry), matrix._json_dump([
            {"sample_id": "case", "side": "upstream", "fields": {"retryable": False, "retryAfterMs": 0}},
            {"sample_id": "case", "side": "rust", "fields": {"retryable": None}},
        ]))

    def test_paired_error_observations_require_same_case_field_and_code(self):
        codes = self.result["observed_codes"]
        pairs = {code: row["paired_samples_by_field"] for code, row in codes.items() if row["paired_samples_by_field"]}
        self.assertEqual(pairs, {
            "AGENT_NOT_FOUND": {"cli.code": sorted("cli-case:" + prefix + case for prefix in ("", "agent.")
                for case in ("archive:absent", "archive:absent-force", "archive:uuid", "archive:uuid-force",
                             "inspect:absent", "stop:id"))},
            "INVALID_TIMESTAMP": {"cli.code": ["cli-case:agent.logs:bad-since", "cli-case:logs:bad-since"]},
            "MISSING_PROMPT": {"cli.code": ["cli-case:agent.send:blank", "cli-case:send:blank"]},
            "host_unknown": {"cli.code": sorted(f"cli-case:host.{verb}:{target}-{variant}"
                for target in ("home", "host") for verb in ("inspect", "enable", "disable", "rm", "update")
                for variant in (("absent", "options") if verb == "update" else ("absent",)))},
            "invalid_cursor": {"payload.code": ["rpc:directory:dir-first-sort-change", "rpc:directory:dir-invalid",
                                               "rpc:directory:dir-notes-query-change", "rpc:workspace:I",
                                               "rpc:workspace:J", "rpc:workspace:S", "rpc:workspace:X"]},
        })
        self.assertEqual({code: row["missing_static_sources"] for code, row in codes.items()
                          if row["missing_static_sources"]}, {"ENOENT": ["upstream"]})
        different_fields = {"TEST_CODE": {"upstream": {"payload.code": ["same"]},
                                          "rust": {"payload.error.code": ["same"], "payload.code": ["other"]}}}
        coverage._link_codes(different_fields, {"errors": []}, {"categories": {"errors": []}})
        self.assertEqual(different_fields["TEST_CODE"]["paired_samples_by_field"], {})
        self.assertEqual(different_fields["TEST_CODE"]["missing_static_sources"], ["upstream", "rust"])

    def test_static_error_evidence_rejects_false_matches_or_missing_upstream_rows(self):
        report = matrix._load_json(self.base / "report.json")
        self.assertEqual(report["extractor"], matrix.EXTRACTOR_VERSION)
        errors = report["categories"]["errors"]
        rust = {e["code"] for e in errors if e["rust"]}
        self.assertFalse({"INVALID", "INTERNAL", "UNSUPPORTED", "UPSTREAM_SECRET_ERROR"}.intersection(rust))
        self.assertEqual(len(rust), 71)
        self.assertEqual(sum(e["status"] == "unverified" for e in errors), 36)
        self.assertFalse(any(e["status"] == "match" for e in errors))
        repairs = {r["item_id"] for r in report["repairs"] if r["category"] == "errors"}
        self.assertNotIn("error:AGENT_NOT_FOUND", repairs)
        self.assertEqual(repairs, {e["id"] for e in errors if e["status"] == "missing"})
        contracts = matrix._load_json(self.base / "contracts.json")
        agent = next(e for e in errors if e["code"] == "AGENT_NOT_FOUND")
        agent["status"] = "match"
        with self.assertRaisesRegex(matrix.MatrixError, "error inventory"):
            coverage._link_codes({}, contracts, report)
        errors.remove(agent)
        with self.assertRaisesRegex(matrix.MatrixError, "error inventory"):
            coverage._link_codes({}, contracts, report)

    def test_inventory_refuses_missing_help_and_static_schema_drift(self):
        contracts = matrix._load_json(self.base / "contracts.json")
        static = matrix._load_json(self.base / "report.json")
        contracts["cli"]["failures"].append({"path": ["logs"]})
        with self.assertRaisesRegex(matrix.MatrixError, "incomplete"):
            coverage._inventory(contracts, static)
        contracts["cli"]["failures"].clear()
        request = next(i for i in static["categories"]["ws"] if i["kind"] == "request")
        request["upstream"]["fields"] = []
        with self.assertRaisesRegex(matrix.MatrixError, "WS report"):
            coverage._inventory(contracts, static)
        static["categories"]["ws"].remove(request)
        with self.assertRaisesRegex(matrix.MatrixError, "omits"):
            coverage._inventory(contracts, static)

    def behavior_reports(self):
        return {name: matrix._load_json(self.base / name) for name in
                ("cli-report.json", *coverage.PAIRED_CLI, "rpc-report.json")}

    def fresh_rows(self):
        # Keep the direction and top-level correlation evidence; resetting just
        # the sample counters ensures mutations reach their intended guard.
        return {key: {**{k: v for k, v in row.items() if k in {"kind", "session_union", "top_level_request_id"}},
                      "sample_ids": []} for key, row in self.result["interfaces"].items()}

    def test_index_rejects_outbound_or_uncorrelated_samples(self):
        for change in ({"session_union": "SessionOutboundMessageSchema"}, {"top_level_request_id": False}):
            reports = self.behavior_reports()
            rows = self.fresh_rows()
            rows[reports["rpc-report.json"]["items"][0]["ws_item_id"]].update(change)
            with self.assertRaisesRegex(matrix.MatrixError, "correlated client RPC"):
                coverage._index_samples(rows, reports)

    def test_index_rejects_unpaired_lists_and_rechecks_as_new_samples(self):
        for mutation in (lambda r: r["items"][0]["rust"].update(id=r["items"][1]["id"]),
                         lambda r: r["items"][1].update(id="cli-case:ls:reverse"),
                         lambda r: r["items"].append(r["items"][0])):
            rows = self.fresh_rows()
            reports = self.behavior_reports()
            mutation(reports["cli-lists-report.json"])
            with self.assertRaisesRegex(matrix.MatrixError, "list.*ID"):
                coverage._index_samples(rows, reports)

    def test_index_rejects_unknown_duplicate_and_orphaned_samples(self):
        for mutation in (lambda rpc: rpc["items"][0].update(ws_item_id="ws:fetch_agents_request"),
                         lambda rpc: rpc["items"].append(rpc["items"][0]),
                         lambda rpc: rpc["repairs"].pop(),
                         lambda rpc: rpc["items"].pop()):
            rows = self.fresh_rows()
            reports = self.behavior_reports()
            mutation(reports["rpc-report.json"])
            with self.assertRaises(matrix.MatrixError):
                coverage._index_samples(rows, reports)


class DirectoryBehaviorTests(unittest.TestCase):
    base = MODULE_PATH.parent

    @classmethod
    def setUpClass(cls):
        cls.vector = matrix._load_json(cls.base / "requests/directory.json")
        report = matrix.build_rpc_report(cls.base / "traces")
        cls.suite = next(s for s in report["suites"] if s["name"] == "directory")
        cls.capable = next(s for s in report["suites"] if s["name"] == "directory-capable")
        cls.rows = {r["request_id"]: r for r in report["items"] if r["suite"] == "directory"}
        cls.actions = {r["item_id"]: r["action"] for r in report["repairs"]}

    def test_directory_query_matches_cwd_subsequence_not_only_title(self):
        # Compare real daemon results, changing only one character under a neutral root.
        with matrix._probe_root("node", self.vector) as parent:
            self.assertNotRegex(str(parent / "project").lower(), r"n.*o.*t.*e")
            for suffix, expected in (("x", [0]), ("t", [0, 2])):
                root = parent / ("node-" + suffix)
                root.mkdir(mode=0o700)
                trace = matrix._capture_daemon("Node", root, root / "node-home" / ".paseo",
                    matrix._node_command(matrix.DEFAULT_UPSTREAM, root), self.vector, 10)
                pages = {p["requestId"]: p for r in trace["records"][3::2]
                         for p in [r["message"]["message"]["payload"]]}
                for key in ("dir-notes", "dir-notes-next"):
                    self.assertEqual(pages[key]["pageInfo"]["totalCount"], 1 + len(expected))
                self.assertEqual([e["agent"]["id"] for e in pages["dir-notes-next"]["entries"]],
                                 [matrix.directory.AGENTS[i] for i in expected])

    def test_directory_fixture_is_exclusive_and_only_used_for_the_whole_reviewed_vector(self):
        matrix._validate_rpc_vector(self.vector, 5)
        edited = json.loads(json.dumps(self.vector))
        edited[0]["message"]["subscribe"] = {}
        for vector in (edited, self.vector[:-1], self.vector[::-1]):
            with self.assertRaisesRegex(matrix.MatrixError, "directory vector"):
                matrix._validate_rpc_vector(vector, 5)
        with self.assertRaisesRegex(matrix.MatrixError, "isolated daemon"):
            matrix.capture_ws_trace("invalid", self.vector)
        self.assertEqual(self.suite["directory_seed"], matrix.directory.evidence())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(ValueError):
                matrix.directory.prepare(root, root / "unrelated", "Rust")
            for side, home in (("Node", root / "node-home/.paseo"), ("Rust", root / "rust-home")):
                matrix.directory.prepare(root, home, side)
                with self.assertRaises(FileExistsError):
                    matrix.directory.prepare(root, home, side)
                agents = [json.loads(f.read_text()) for f in sorted((home / "agents").glob("*.json"))]
                self.assertEqual([a["id"] for a in agents], list(matrix.directory.AGENTS))
                for agent in agents:
                    self.assertEqual((agent["lastStatus"], agent["resumeOnStartup"], agent["cwd"]),
                                     ("closed", False, str(root / "project")))
                    self.assertNotIn("persistence", agent)

    def test_client_capability_effect_uses_the_same_requests_seed_and_rust_build(self):
        self.assertEqual(self.capable["directory_seed"], self.suite["directory_seed"])
        self.assertEqual(self.capable["binary_sha256"], self.suite["binary_sha256"])
        self.assertEqual(self.capable["client_capabilities"], {"background_agents": True})
        self.assertEqual(self.capable["directory"]["matching_order_and_page_info"], 3)
        same = {"added": [], "removed": []}
        added = {"added": [matrix.directory.AGENTS[-1]], "removed": []}
        self.assertEqual(self.capable["membership_vs_directory"], {
            "upstream": {"dir-all": same, "past-all": same, "dir-background": added,
                         "dir-background-filter": added, "past-background-filter": added},
            "rust": {"dir-all": same, "past-all": None, "dir-background": same,
                     "dir-background-filter": same, "past-background-filter": None},
        })
        vector = matrix._load_json(self.base / "requests/directory-capable.json")
        for side in ("node", "rust"):
            baseline = matrix._read_trace(self.base / f"traces/{side}-directory.json")
            trace = matrix._load_json(self.base / f"traces/{side}-directory-capable.json")
            matrix._check_rpc_capture(trace, vector, side)
            records = trace["records"]
            self.assertNotIn("capabilities", baseline[0]["message"])
            self.assertEqual(records[0]["message"].pop("capabilities"), {"background_agents": True})
            self.assertEqual(records[0], baseline[0])
            with self.assertRaisesRegex(matrix.MatrixError, "request 0"):
                matrix._check_rpc_capture(trace, vector, side)
            records[2]["message"]["message"]["includeBackground"] = True
            with self.assertRaisesRegex(ValueError, "unpaired"):
                matrix.directory.capability_effect(baseline, records)

    def test_directory_evidence_rejects_missing_seed_invalid_shapes_and_forged_node_cursors(self):
        for name, mutate in {
            "wrong seed": lambda t, p: t["directory_seed"].update(sha256="0" * 64),
            "missing seed": lambda t, p: t.pop("directory_seed"),
            "empty seed": lambda t, p: p["dir-all"].update(entries=[]),
            "duplicate": lambda t, p: p["dir-all"]["entries"].append(p["dir-all"]["entries"][0]),
            "not closed": lambda t, p: p["dir-all"]["entries"][0]["agent"].update(status="running"),
            "wrong agent": lambda t, p: p["dir-all"]["entries"][0]["agent"].update(id="other"),
            "no placement": lambda t, p: p["dir-all"]["entries"][0].pop("project"),
            "boolean count": lambda t, p: p["dir-all"]["pageInfo"].update(totalCount=True),
            "missing cursor": lambda t, p: p["dir-all"]["pageInfo"].pop("prevCursor"),
            "foreign cursor": lambda t, p: p["past-notes"]["pageInfo"].update(nextCursor="other"),
            "bad error": lambda t, p: p["dir-invalid"].update(entries=[]),
        }.items():
            with self.subTest(name=name), self.assertRaisesRegex(matrix.MatrixError, "directory"):
                trace = matrix._load_json(self.base / "traces/node-directory.json")
                payloads = [r["message"]["message"]["payload"] for r in trace["records"][3::2]]
                mutate(trace, {p["requestId"]: p for p in payloads})
                matrix._check_rpc_capture(trace, self.vector, "node")

    def test_filters_counts_and_background_capability_are_separate_from_descriptor_mismatches(self):
        self.assertEqual(self.suite["directory"], {"paired_pages": 21, "matching_order_and_page_info": 19,
                         "matching_subscription_ids": 0, "common_entries": 36, "matching_projects": 36, "matching_agents": 0})
        a, b, c, d, e = matrix.directory.AGENTS
        for case, ids in {"all": [b,c,a], "archive": [d,b,c,a], "only": [d], "active": [b,c,a],
                          "parents": [b,a], "group": [c,a], "attention-only": [a], "no-status": [],
                          "key": [b,c,a], "key-stored": [], "empty": []}.items():
            row = self.rows["dir-" + case]
            for side in ("upstream", "rust"):
                self.assertEqual(row[side]["page"]["ordered_ids"], ids)
                self.assertEqual(row[side]["page"]["totalCount"], len(ids))
            self.assertEqual(row["status"], "changed")
            self.assertIn("subscriptionId", self.actions[row["id"]])
        for case in ("dir-background", "dir-background-filter"):
            row = self.rows[case]
            self.assertEqual(row["upstream"]["page"]["ordered_ids"], [b,c,a])
            self.assertEqual(row["rust"]["page"]["ordered_ids"], [e,b,c,a])
            self.assertEqual(row["directory"]["matching_projects"], 3)
            self.assertIn("background_agents", self.actions[row["id"]])
        self.assertEqual(self.rows["dir-empty"]["changes"],
                         [{"path": "/message/message/payload/subscriptionId", "status": "extra"}])

    def test_node_cursors_also_issued_by_rust_and_invalid_cursor_semantics(self):
        a, b, c, _, _ = matrix.directory.AGENTS
        for case, ids in {"dir-first": [b,c,a], "dir-by-title": [b,c,a],
                          "dir-attention": [a,b,c], "dir-notes": [b,a]}.items():
            first, last = self.rows[case], self.rows[case + "-next"]
            self.assertEqual(last["directory"]["cursor_from"], {"node_request_id": case, "also_issued_by_rust": True})
            for side in ("upstream", "rust"):
                one, two = first[side]["page"], last[side]["page"]
                self.assertEqual(one["ordered_ids"] + two["ordered_ids"], ids)
                self.assertEqual((one["hasMore"], two["hasMore"], two["has_prev_cursor"]), (True, False, True))
                self.assertEqual((one["totalCount"], two["totalCount"]), (len(ids), len(ids)))
        for case in ("dir-invalid", "dir-notes-query-change", "dir-first-sort-change"):
            row = self.rows[case]
            self.assertEqual(row["status"], "match")
            self.assertEqual(row["upstream"]["error_fields"]["code"], "invalid_cursor")
            self.assertIn("cursor", row["upstream"]["error_fields"]["error"])

    def test_history_archive_search_and_unsupported_error_are_not_empty_rust_pages(self):
        a, b, c, d, _ = matrix.directory.AGENTS
        for case, ids in {"all": [d,b,c,a], "first": [d,b], "first-next": [c,a], "visible": [b,c,a],
                          "archive": [d], "notes": [b], "notes-next": [d,a], "project": [d,b,c,a],
                          "scoped": [], "empty": [], "background-filter": [d,b,c,a]}.items():
            row = self.rows["past-" + case]
            self.assertEqual(row["status"], "unsupported")
            self.assertEqual(row["upstream"]["page"]["ordered_ids"], ids)
            self.assertNotIn("totalCount", row["upstream"]["page"])
            self.assertNotIn("page", row["rust"])
            self.assertEqual(row["rust"]["error_fields"]["code"], "UNSUPPORTED_REQUEST")
            if case.endswith("-next"):
                self.assertIsNone(row["directory"]["cursor_from"]["also_issued_by_rust"])
        row = self.rows["past-invalid"]
        self.assertEqual(row["status"], "changed")  # both errors, but not the same code
        self.assertEqual(row["upstream"]["error_fields"]["code"], "invalid_cursor")
        self.assertEqual(row["rust"]["error_fields"]["code"], "UNSUPPORTED_REQUEST")
        self.assertIn("invalid_cursor", self.actions[row["id"]])


class TimelineBehaviorTests(unittest.TestCase):
    base = MODULE_PATH.parent

    def setUp(self):
        self.requests = matrix._load_json(self.base / "requests/timeline.json")
        self.captures = {side: matrix._load_json(self.base / f"traces/{side}-timeline.json")
                         for side in ("node", "rust")}
        self.pages = {}
        for side, trace in self.captures.items():
            matrix._check_rpc_capture(trace, self.requests, side)
            payloads = [record["message"]["message"]["payload"] for record in trace["records"][3::2]]
            self.pages[side] = {payload["requestId"]: payload for payload in payloads}

    def test_closed_history_and_cursor_binding_require_a_reviewed_isolated_run(self):
        matrix._validate_rpc_vector(self.requests, 5)
        for vector in (self.requests[:-1], self.requests[::-1], self.requests * 2):
            with self.assertRaisesRegex(matrix.MatrixError, "Timeline vector"):
                matrix._validate_rpc_vector(vector, 5)
        self.requests[1]["message"]["cursor"]["seq"] = True
        with self.assertRaisesRegex(matrix.MatrixError, "Timeline vector"):
            matrix._validate_rpc_vector(self.requests, 5)
        with self.assertRaisesRegex(matrix.MatrixError, "isolated Timeline"):
            matrix.capture_ws_trace("invalid", self.requests)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            home = root / "rust-home"
            matrix.timeline.prepare(root, home, "Rust")
            with self.assertRaises(FileExistsError):
                matrix.timeline.prepare(root, home, "Rust")
            seed = json.loads(next((home / "agents").glob("*.json")).read_text())
            self.assertEqual((seed["lastStatus"], seed["resumeOnStartup"]), ("closed", False))
            rows = next((home / "timelines").glob("*.jsonl")).read_text().splitlines()
            self.assertEqual([json.loads(row)["seq"] for row in rows], list(range(1, 9)))

    def test_seed_epoch_correlations_and_page_types_cannot_be_forged(self):
        for name, change in {
            "missing seed": lambda t: t.pop("timeline_seed"),
            "different seed": lambda t: t["timeline_seed"].update(sha256="0" * 64),
            "different epoch": lambda t: t["records"][5]["message"]["message"]["payload"].update(epoch="other"),
            "foreign cursor": lambda t: t["records"][3]["message"]["message"]["payload"]["endCursor"].update(epoch="x"),
            "wrong origin": lambda t: t["records"][5]["message"]["message"]["payload"]["endCursor"].update(seq=5),
            "boolean seq": lambda t: t["records"][5]["message"]["message"]["payload"]["startCursor"].update(seq=True),
            "empty history": lambda t: t["records"][13]["message"]["message"]["payload"].update(entries=[]),
            "missing cursor": lambda t: t["records"][9]["message"]["message"]["payload"].pop("startCursor"),
            "not closed": lambda t: t["records"][3]["message"]["message"]["payload"]["agent"].update(status="idle"),
            "missing results": lambda t: t["records"][-1]["message"]["message"]["payload"].pop("prompts"),
        }.items():
            with self.subTest(name=name), self.assertRaises(matrix.MatrixError):
                trace = json.loads(json.dumps(self.captures["node"]))
                change(trace)
                matrix._check_rpc_capture(trace, self.requests, "node")

    def test_projected_pages_cover_fragments_interleaved_tool_and_cursor_boundaries(self):
        for side, pages in self.pages.items():
            with self.subTest(side=side):
                tail, older, newer = [pages[f"history-{name}"] for name in ("tail", "before", "after")]
                entries = pages["history-all"]["entries"]
                self.assertEqual(older["entries"] + newer["entries"], entries)
                self.assertEqual(newer["entries"], tail["entries"])
                self.assertEqual((newer["direction"], newer["mergeWindow"]), ("after", True))
                self.assertEqual([(e["seqStart"], e["seqEnd"]) for e in entries],
                                 [(1, 1), (2, 3), (4, 6), (5, 5), (7, 7), (8, 8)])
                self.assertEqual(entries[1]["item"]["text"], "part two")
                self.assertEqual(entries[1]["collapsed"], ["assistant_merge"])
                self.assertEqual(entries[2]["collapsed"], ["tool_lifecycle"])
                self.assertEqual(entries[2]["sourceSeqRanges"], [{"startSeq": 4, "endSeq": 4}, {"startSeq": 6, "endSeq": 6}])
                self.assertEqual(pages["history-span"]["entries"], entries[2:])  # limit 3, 4 returned
                self.assertEqual(pages["history-turn"]["entries"], entries[4:])
                inside = pages["history-inside-span"]
                self.assertEqual(inside["entries"], [entries[2]])
                self.assertEqual((inside["startCursor"]["seq"], inside["endCursor"]["seq"]), (6, 6))
                for name, flags in (("before-first", (False, True)), ("after-last", (True, False))):
                    page = pages["history-" + name]
                    self.assertEqual((page["entries"], page["startCursor"], page["endCursor"]), ([], None, None))
                    self.assertEqual((page["hasOlder"], page["hasNewer"]), flags)
                for name, flags in (("stale", (True, False)), ("future", (False, True))):
                    page = pages["history-" + name]
                    self.assertTrue(page["reset"])
                    self.assertEqual((page["staleCursor"], page["gap"]), flags)
                    self.assertEqual(page["entries"], tail["entries"])

    def test_report_separates_closed_descriptor_and_canonical_projection_deltas(self):
        report = matrix.build_rpc_report(self.base / "traces")
        suite = next(s for s in report["suites"] if s["name"] == "timeline")
        self.assertEqual(suite["timeline_seed"], matrix.timeline.evidence())
        self.assertEqual(suite["history"], {"pages": 12, "matching_agents": 0,
                                           "matching_pages_excluding_agent": 11, "matching_entries": 11})
        repairs = {r["item_id"]: r for r in report["repairs"]}
        pages = {r["request_id"]: r for r in report["items"] if "timeline" in r}
        for name, row in pages.items():
            self.assertEqual(row["status"], "changed")
            self.assertFalse(row["timeline"]["agent_match"])
            self.assertEqual(row["timeline"]["page_match"], name != "history-canonical")
            self.assertEqual(row["timeline"]["entries_match"], name != "history-canonical")
            self.assertIn("agent_snapshot", repairs[row["id"]]["action"])
            self.assertNotIn("缺失 Agent", repairs[row["id"]]["action"])
        self.assertEqual(pages["history-after"]["timeline"]["cursor_from"],
                         {"request_id": "history-before", "field": "endCursor"})
        canonical = pages["history-canonical"]
        self.assertIn("canonical", repairs[canonical["id"]]["action"])
        self.assertEqual(canonical["upstream"]["page"], pages["history-all"]["upstream"]["page"])
        self.assertEqual(canonical["rust"]["page"]["projection"], "canonical")
        self.assertEqual(canonical["rust"]["page"]["entry_spans"], [[n, n] for n in range(1, 9)])
        self.assertIn("/message/message/payload/entries/1/timestamp", {c["path"] for c in canonical["changes"]})

    def test_search_cursor_role_counts_and_prompt_index_are_not_empty_rust_results(self):
        report = matrix.build_rpc_report(self.base / "traces")
        rows = {r["request_id"]: r for r in report["items"] if r["suite"] == "timeline" and "timeline" not in r}
        self.assertEqual(len(rows), 5)
        for row in rows.values():
            self.assertEqual(row["status"], "unsupported")
            self.assertEqual(row["rust"]["error_fields"]["code"], "UNSUPPORTED_REQUEST")
            self.assertEqual(row["upstream"]["error_fields"], {"error": None})
            self.assertNotIn("locations", row["rust"])
            self.assertNotIn("prompt_seqs", row["rust"])
        hits = [{"seq": 5, "role": "assistant", "count": 3}, {"seq": 7, "role": "user", "count": 1},
                {"seq": 8, "role": "assistant", "count": 1}]
        self.assertEqual(rows["history-search-roles"]["upstream"]["locations"], hits)
        self.assertEqual(rows["history-search-cursor"]["upstream"]["locations"], hits[1:])
        self.assertEqual(rows["history-search-merged"]["upstream"]["locations"], [{"seq": 3, "role": "assistant", "count": 1}])
        self.assertEqual(rows["history-search-empty"]["upstream"]["locations"], [])
        self.assertEqual(rows["history-prompts"]["upstream"]["prompt_seqs"], [1, 7])
        self.assertNotIn('"preview"', json.dumps(report))
        self.assertNotIn("part two", json.dumps(report))

    def test_capture_binds_epoch_only_and_trace_preserves_event_timestamps(self):
        recorder = matrix.timeline.Recorder()
        with self.assertRaises(ValueError):
            recorder.bind(self.requests[1])
        response = self.captures["node"]["records"][3]
        payload = response["message"]["message"]["payload"]
        for obj in (payload, payload["startCursor"], payload["endCursor"]):
            obj["epoch"] = "observed"
        recorder.observe("fetch_agent_timeline_request", response)
        self.assertEqual(recorder.bind(self.requests[1])["message"]["cursor"], {"seq": 7, "epoch": "observed"})
        self.assertEqual(self.requests[1]["message"]["cursor"]["epoch"], "<epoch:1>")
        self.assertEqual(recorder.bind(self.requests[8])["message"]["cursor"]["epoch"], "rp5l-expired")
        self.assertEqual(recorder.bind(self.requests[-3])["message"]["cursor"], 5)
        before = json.loads(json.dumps(response))
        payload["entries"][0]["timestamp"] = "2026-01-01T00:00:08.000Z"
        changes = matrix.compare_trace_records([before], [response])["mismatches"][0]["changes"]
        self.assertEqual(changes, [{"path": "/message/message/payload/entries/0/timestamp", "status": "changed"}])
        payload["epoch"] = "other"
        with self.assertRaisesRegex(ValueError, "inconsistent epoch"):
            recorder.observe("fetch_agent_timeline_request", response)


class ProjectLifecycleTests(unittest.TestCase):
    base = MODULE_PATH.parent
    node = base / "traces/node-project.json"
    vector = base / "requests/project.json"

    def test_node_registration_conflicts_and_restart_replay_real_daemon(self):
        requests = matrix._load_json(self.vector)
        capture = matrix.capture_node_trace(matrix.DEFAULT_UPSTREAM, requests, timeout=10)
        matrix._check_rpc_capture(capture, requests, "node")
        rows = matrix.node_replay_expected(matrix._read_trace(self.node), matrix.DEFAULT_UPSTREAM)
        self.assertTrue(matrix._json_dump(rows) == matrix._json_dump(capture["records"]),
                        "review project replies, both handshakes and file evidence before updating fixtures")
        self.assertNotRegex(json.dumps(capture), r"/home/ubuntu/|paseo-parity-|127\.0\.0\.1:\d+|prj_[0-9a-f]+|srv_[A-Za-z0-9]")
        self.assertEqual(capture["restart_before"], "project-list-restarted")
        self.assertEqual(len(rows), 26)
        self.assertEqual(rows[0], rows[20])
        for i in (1, 21):
            self.assertEqual(rows[i]["message"]["message"]["payload"]["serverId"], "<server:1>")
        cases = {row["message"]["message"]["payload"]["requestId"]: matrix._rpc_observation(row, lifecycle=True)
                 for row in rows[1::2] if row["message"]["message"]["type"] != "status"}
        self.assertEqual(len(cases), 11)
        self.assertEqual(cases["project-list-empty"]["projects"], [])
        project = [{"projectId": "prj_<hex16:1>", "projectKey": "host:<server:1>:<project>"}]
        for step in ("project-add", "project-list-added", "project-list-restarted"):
            self.assertEqual(cases[step]["projects"], project)
        for key in ("config", "revision", "file_after"):
            self.assertIsNone(cases["project-read-empty"][key])
        version = {"mtimeMs": "<mtime:1>", "size": 3}
        saved = {"config": {}, "revision": version, "sha256": matrix.hashlib.sha256(b"{}\n").hexdigest()}
        for step in ("write-new", "read-saved", "read-retained", "read-restarted"):
            observed = cases["project-" + step]
            self.assertIs(observed["ok"], True)
            self.assertEqual(observed["config"], {})
            self.assertEqual(observed["revision"], version)
            self.assertEqual(observed["file_after"], saved)
        for suffix in ("null", "stale"):
            observed = cases["project-conflict-" + suffix]
            self.assertIs(observed["ok"], False)
            self.assertEqual(observed["error_fields"]["error"], {"code": "stale_project_config", "currentRevision": version})
            self.assertEqual(observed["file_after"], saved)
        self.assertTrue(all(value is True for value in matrix.project.restart_summary(rows).values()))

    def test_project_seed_requires_reviewed_timestamp_initial_evidence_and_exclusive_creation(self):
        path = self.base / "requests/project-edit.json"
        requests = matrix._load_json(path)
        for index, fields in ((2, {"config": {"scripts": {}}}), (4, {"expectedRevision": {"size": 3, "mtimeMs": 1}})):
            changed = matrix._load_json(path)
            changed[index]["message"].update(fields)
            with self.assertRaises(matrix.MatrixError):
                matrix._validate_rpc_vector(changed, 5)
        trace = matrix._load_json(self.base / "traces/node-project-edit.json")
        matrix._check_rpc_capture(trace, requests, "node")
        self.assertTrue(all(v is True for v in matrix.project.retry_summary(trace["records"]).values()))
        self.assertEqual(trace["records"][11]["file_after"]["revision"]["size"], 21)
        trace["seed_file"]["revision"]["mtimeMs"] = 1
        with self.assertRaises(matrix.MatrixError):
            matrix._check_rpc_capture(trace, requests, "node")
        trace.pop("seed_file")
        with self.assertRaises(matrix.MatrixError):
            matrix._check_rpc_capture(trace, requests, "node")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "project").mkdir()
            recorder = matrix.project.Recorder(root)
            self.assertEqual(recorder.seed(), matrix.project.SEED_FILE)
            with self.assertRaises(FileExistsError):
                recorder.seed()

    def test_rust_registered_project_fixture_and_live_replay_when_build_supplied(self):
        requests = matrix._load_json(self.vector)
        saved = matrix._load_json(self.base / "traces/rust-project.json")
        matrix._check_rpc_capture(saved, requests, "rust")
        self.assertNotRegex(json.dumps(saved), r"/home/ubuntu/|paseo-parity-|127\.0\.0\.1:\d+|prj_[0-9a-f]+|srv_[A-Za-z0-9]")
        binary, messages = os.getenv("PARITY_RUST_DAEMON"), os.getenv("PARITY_CARGO_MESSAGES")
        if binary or messages:
            self.assertTrue(binary and messages, "supply both Rust build inputs")
            live = matrix.capture_rust_trace(Path(binary), Path(messages), requests, timeout=10)
            self.assertTrue(matrix._json_dump(saved["records"]) == matrix._json_dump(live["records"]),
                            "review Rust project evidence before updating the fixture")

    def test_report_separates_registration_from_file_and_api_retention(self):
        report = matrix.build_rpc_report(self.base / "traces")
        suite = next(s for s in report["suites"] if s["name"] == "project")
        restart = suite["restart"]
        self.assertEqual((suite["rpc_requests"], restart["hello_index"], restart["handshake_changes"]), (11, 20, 129))
        self.assertEqual(restart["before_request_id"], "project-list-restarted")
        self.assertTrue(all(v is True for v in restart["upstream"].values()))
        self.assertEqual(restart["rust"], {
            "same_server_id": True, "same_project_id": True, "same_project_key": True,
            "file_present_before": False, "file_present_after": False,
            "same_file_content_and_revision": None, "same_api_config_and_revision": None,
        })
        rows = [item for item in report["items"] if item["suite"] == "project"]
        self.assertEqual([r["response_index"] for r in rows], [*range(3, 20, 2), 23, 25])
        self.assertEqual([r["phase"] for r in rows], ["initial"] * 9 + ["restarted"] * 2)
        cases = {r["request_id"]: r for r in rows}
        self.assertEqual({r["request_id"] for r in rows if r["status"] == "match"},
                         {"project-list-empty", "project-read-empty"})
        added = cases["project-add"]
        self.assertNotIn("errorCode", added["upstream"])
        self.assertIsNone(added["rust"]["errorCode"])
        self.assertEqual(added["rust"]["projects"], [{"projectId": "prj_<hex32:1>", "projectKey": "<project>"}])
        self.assertIn({"path": "/message/message/payload/project/projectIconRevision", "status": "missing"}, added["changes"])
        repairs = {item["item_id"]: item for item in report["repairs"]}
        self.assertIn("crates/paseo-daemon/src/persistent_directory.rs", repairs[added["id"]]["targets"])
        for step in ("write-new", "conflict-null", "conflict-stale"):
            row = cases["project-" + step]
            self.assertEqual(row["rust"]["response_type"], "rpc_error")
            self.assertEqual(row["rust"]["error_fields"]["code"], "INVALID_REQUEST")
            self.assertIsNone(row["rust"]["file_after"])
            self.assertIn({"path": "/file_after", "status": "changed"}, row["changes"])
            self.assertIn("crates/paseo-protocol/src/generated.rs", repairs[row["id"]]["targets"])
            if step.startswith("conflict"):
                self.assertIn("stale_project_config.currentRevision", repairs[row["id"]]["action"])
                self.assertEqual(row["upstream"]["error_fields"]["error"]["currentRevision"],
                                 row["upstream"]["file_after"]["revision"])
        for step in ("read-saved", "read-retained", "read-restarted"):
            row = cases["project-" + step]
            self.assertIs(row["rust"]["ok"], True)
            self.assertIsNone(row["rust"]["config"])
            self.assertIsNone(row["rust"]["revision"])
            self.assertIsNone(row["rust"]["file_after"])

    def test_seeded_file_distinguishes_failed_write_from_read_bug_and_measures_conditional_retry(self):
        report = matrix.build_rpc_report(self.base / "traces")
        suite = next(s for s in report["suites"] if s["name"] == "project-edit")
        self.assertNotIn("restart", suite)
        self.assertEqual(suite["rpc_requests"], 6)
        self.assertEqual(suite["seed_file"], matrix.project.SEED_FILE)
        summary = suite["conditional_retry"]
        self.assertTrue(all(v is True for v in summary["upstream"].values()))
        self.assertEqual(summary["rust"], {
            "initial_read_matches_file": False, "stale_preserved_seed": True,
            "reported_revision_matches_retry": None, "retry_saved_edit": False, "final_read_matches_file": False,
        })
        cases = {r["request_id"]: r for r in report["items"] if r["suite"] == "project-edit"}
        seed = suite["seed_file"]
        for step in ("edit-read-seed", "edit-stale", "edit-read-retained"):
            row = cases[step]
            for side in ("rust", "upstream"):
                self.assertEqual(row[side]["file_after"], seed)
            self.assertFalse(any(c["path"].startswith("/file_after") for c in row["changes"]))
        self.assertIsNone(cases["edit-read-seed"]["rust"]["config"])
        self.assertEqual(cases["edit-read-seed"]["upstream"]["config"], {})
        self.assertEqual(cases["edit-stale"]["upstream"]["error_fields"], {
            "error": {"code": "stale_project_config", "currentRevision": {"mtimeMs": 1700000000000, "size": 3}}})
        for step in ("edit-stale", "edit-retry"):
            self.assertEqual(cases[step]["rust"]["error_fields"]["code"], "INVALID_REQUEST")
            self.assertNotIn("retryable", cases[step]["rust"]["error_fields"])
        updated = {"config": {"worktree": {}}, "revision": {"mtimeMs": "<mtime:1>", "size": 21},
                   "sha256": matrix.hashlib.sha256(b'{\n  "worktree": {}\n}\n').hexdigest()}
        for step in ("edit-retry", "edit-read-final"):
            self.assertEqual(cases[step]["upstream"]["file_after"], updated)
            self.assertEqual(cases[step]["upstream"]["revision"], updated["revision"])
            self.assertEqual(cases[step]["rust"]["file_after"], seed)

    def test_only_complete_approved_project_sequence_can_bind_temporary_paths(self):
        requests = matrix._load_json(self.vector)
        matrix._validate_rpc_vector(requests, 5)
        for index, fields in ((1, {"cwd": "/not-a-fixture"}), (3, {"repoRoot": ".."}),
                              (4, {"config": {"scripts": {}}}), (6, {"config": {"worktree": {"setup": []}}}),
                              (7, {"expectedRevision": {"size": 3, "mtimeMs": False}}), (9, {"sync": {}})):
            with self.subTest(index=index), self.assertRaises(matrix.MatrixError):
                changed = matrix._load_json(self.vector)
                changed[index]["message"].update(fields)
                matrix._validate_rpc_vector(changed, 5)
        for bad in (requests[:-1], requests[1:2], requests[4:5], requests[::-1], requests * 2):
            with self.assertRaises(matrix.MatrixError):
                matrix._validate_rpc_vector(bad, 5)
        with self.assertRaisesRegex(matrix.MatrixError, "isolated daemon"):
            matrix.capture_ws_trace("not-an-endpoint", requests)

    def test_project_replay_rejects_missing_or_unreviewed_evidence(self):
        requests = matrix._load_json(self.vector)
        mutations = {
            "missing reboot": lambda t: t.pop("restart_before"),
            "wrong phase": lambda t: t.update(restart_before="project-read-restarted"),
            "second hello": lambda t: t["records"][20]["message"]["auth"].update(token="private-test"),
            "second handshake": lambda t: t["records"][21]["message"]["message"]["payload"].update(status="other"),
            "missing server": lambda t: t["records"][21]["message"]["message"]["payload"].pop("serverId"),
            "unexpected push": lambda t: t["records"][5].update(events_before=[{}]),
            "extra id": lambda t: t["records"][5]["message"].update(requestId="project-add"),
            "unbound path": lambda t: t["records"][7]["message"]["message"]["payload"]["projects"][0].update(projectRootPath="/private-test"),
            "missing file": lambda t: t["records"][9].pop("file_after"),
            "invalid file": lambda t: t["records"][11]["file_after"].update(sha256="private-test"),
            "invalid size": lambda t: t["records"][13]["file_after"]["revision"].update(size=False),
            "conflict version": lambda t: t["records"][15]["message"]["message"]["payload"]["error"].pop("currentRevision"),
            "config contents": lambda t: t["records"][19]["message"]["message"]["payload"].update(config={"secret": "private-test"}),
            "restart read": lambda t: t["records"][-1]["message"]["message"]["payload"].update(requestId="other"),
        }
        for reason, mutate in mutations.items():
            with self.subTest(reason=reason):
                trace = matrix._load_json(self.node)
                mutate(trace)
                with self.assertRaises(matrix.MatrixError) as raised:
                    matrix._check_rpc_capture(trace, requests, "node")
                self.assertNotIn("private-test", str(raised.exception))

    def test_project_identity_and_revision_drift_are_not_erased(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            project = root / "project"
            project.mkdir()
            recorder = matrix.project.Recorder(root)
            data = {"projectId": "prj_ffee", "serverId": "srv_one", "mtimeMs": 123.25,
                    "projectKey": "host:srv_one:" + str(project)}
            first = recorder.observe(None, data)
            self.assertEqual(recorder.observe(None, data), first)
            second = recorder.observe(None, {**data, "serverId": "srv_two", "projectId": "prj_aabb", "mtimeMs": 124})
            self.assertEqual({d["path"] for d in matrix._trace_changes(first, second)},
                             {"/serverId", "/projectId", "/mtimeMs"})
            self.assertEqual(first["projectKey"], "host:<server:1>:<project>")
            file = project / "paseo.json"
            file.write_text('{"unknown":true}', encoding="utf-8")
            with self.assertRaises(ValueError):
                recorder.observe("read_project_config_request", {})
            file.unlink()
            file.symlink_to(root / "missing")
            with self.assertRaises(OSError):
                recorder.observe("read_project_config_request", {})

        rows = matrix._read_trace(self.node)
        rows[23]["message"]["message"]["payload"]["projects"][0]["projectId"] = "prj_<hex16:2>"
        rows[25]["message"]["message"]["payload"]["revision"]["mtimeMs"] = "<mtime:2>"
        summary = matrix.project.restart_summary(rows)
        self.assertIs(summary["same_project_id"], False)
        self.assertIs(summary["same_api_config_and_revision"], False)
        self.assertIs(summary["same_file_content_and_revision"], True)


class SafetyTests(unittest.TestCase):
    def test_rust_probe_rejects_missing_foreign_and_incomplete_build_evidence_before_launch(self):
        requests = matrix._load_json(MODULE_PATH.parent / "requests/daemon-status.json")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "paseo-daemon"
            binary.write_text(f"#!/bin/sh\ntouch '{root}/launched'\n", encoding="utf-8")
            binary.chmod(0o700)
            messages = root / "cargo.jsonl"
            artifact = {
                "reason": "compiler-artifact", "executable": str(binary),
                "manifest_path": str(MODULE_PATH.parents[2] / "crates/paseo-daemon/Cargo.toml"),
                "target": {"kind": ["bin"], "name": "paseo-daemon",
                           "src_path": str(MODULE_PATH.parents[2] / "crates/paseo-daemon/src/main.rs")},
            }
            finished = {"reason": "build-finished", "success": True}
            for stream in [None, [artifact], [artifact, {**finished, "success": False}],
                           [{**artifact, "manifest_path": "other/Cargo.toml"}, finished],
                           [{**artifact, "executable": "other/paseo-daemon"}, finished]]:
                with self.subTest(stream=stream):
                    if stream is not None:
                        messages.write_text("".join(json.dumps(row) + "\n" for row in stream), encoding="utf-8")
                    with self.assertRaisesRegex(matrix.MatrixError, "Cargo"):
                        matrix.capture_rust_trace(binary, messages, requests)
                    self.assertFalse((root / "launched").exists())
            messages.write_text(json.dumps(artifact) + "\n" + json.dumps(finished), encoding="utf-8")
            newer = messages.stat().st_mtime + 1
            os.utime(binary, (newer, newer))
            with self.assertRaisesRegex(matrix.MatrixError, "newer"):
                matrix.capture_rust_trace(binary, messages, requests)
            self.assertFalse((root / "launched").exists())

    def test_isolated_probes_reject_unrelated_or_uncorrelatable_vectors(self):
        valid = matrix._load_json(MODULE_PATH.parent / "requests/daemon-status.json")[0]
        for requests in ([], [{"type": "hello"}], [{"type": "session", "message": {}}], [valid, valid]):
            with self.subTest(requests=requests), self.assertRaisesRegex(matrix.MatrixError, "isolated probe"):
                matrix.capture_rust_trace(Path("absent"), Path("absent"), requests)

    def test_trace_loader_rejects_incomplete_or_empty_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.json"
            for bad in ([], [None], {"records": [{}], "complete": False}, {"records": [{}, {}], "rpc_requests": 1}):
                with self.subTest(bad=bad), self.assertRaises(matrix.MatrixError):
                    matrix._write_json(path, bad)
                    matrix._read_trace(path)

    def test_live_endpoint_rejects_non_loopback_and_production_port(self):
        self.assertEqual(matrix.validate_endpoint("127.0.0.1:8812"), ("127.0.0.1", 8812))
        for endpoint in ("example.com:8812", "127.0.0.1:6767", "http://localhost", "wss://localhost:9000", "ws://user@localhost:9000", "ws://[::1"):
            with self.subTest(endpoint=endpoint), self.assertRaises(matrix.MatrixError):
                matrix.validate_endpoint(endpoint)

    def test_probe_ws_rejects_nonconforming_masked_server_frame(self):
        with self.assertRaisesRegex(matrix.MatrixError, "must not be masked"):
            matrix._read_ws_message(io.BytesIO(bytes((0x81, 0x81, 0, 0, 0, 0, ord("x")))), object())

    def test_probe_ws_rejects_noncanonical_frame_length_encoding(self):
        with self.assertRaisesRegex(matrix.MatrixError, "non-canonical"):
            matrix._read_ws_message(io.BytesIO(bytes((0x81, 126, 0, 1))), object())

    def test_probe_ws_performs_real_loopback_handshake_and_redacts_capture(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        server.settimeout(2)
        port = server.getsockname()[1]
        received = []
        server_errors = []

        def receive_exact(connection, size):
            chunks = bytearray()
            while len(chunks) < size:
                chunk = connection.recv(size - len(chunks))
                if not chunk:
                    raise AssertionError("unexpected client disconnect")
                chunks.extend(chunk)
            return bytes(chunks)

        def serve_one():
            try:
                connection, _ = server.accept()
                with connection:
                    connection.settimeout(2)
                    request_head = bytearray()
                    while not request_head.endswith(b"\r\n\r\n"):
                        request_head.extend(connection.recv(1024))
                    headers = {}
                    for line in request_head.decode("ascii").split("\r\n")[1:]:
                        if ":" in line:
                            name, value = line.split(":", 1)
                            headers[name.lower()] = value.strip()
                    accept = matrix.base64.b64encode(
                        __import__("hashlib").sha1((headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
                    ).decode("ascii")
                    connection.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n").encode("ascii"))
                    _, second = receive_exact(connection, 2)
                    size = second & 0x7F
                    if size == 126:
                        size = int.from_bytes(receive_exact(connection, 2), "big")
                    mask = receive_exact(connection, 4)
                    payload = receive_exact(connection, size)
                    decoded = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
                    received.append(json.loads(decoded))
                    response = json.dumps({"type": "session", "message": {"type": "demo.response", "payload": {"requestId": "req-1", "apiToken": "loopback-secret", "nodePath": "/home/example/node", "listen": "127.0.0.1:12345", "error": {"code": "DENIED", "retryable": False}}}}, separators=(",", ":")).encode("utf-8")
                    if len(response) < 126:
                        connection.sendall(bytes((0x81, len(response))) + response)
                    else:
                        connection.sendall(bytes((0x81, 126)) + len(response).to_bytes(2, "big") + response)
            except BaseException as exc:
                server_errors.append(exc)

        worker = threading.Thread(target=serve_one, daemon=True)
        worker.start()
        try:
            records = matrix.capture_ws_trace(
                f"ws://127.0.0.1:{port}/rpc?mode=probe",
                [{"type": "session", "message": {"type": "demo.request", "requestId": "req-1", "apiToken": "input-secret"}}],
                timeout=2,
            )
        finally:
            worker.join(timeout=3)
            server.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(server_errors, [])
        self.assertEqual(received[0]["message"]["type"], "demo.request")
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["message"]["message"]["apiToken"], "<redacted>")
        self.assertEqual(records[1]["message"]["message"]["payload"]["error"], {"code": "DENIED", "retryable": False})
        self.assertEqual(records[1]["message"]["message"]["payload"]["apiToken"], "<redacted>")
        self.assertEqual(records[1]["message"]["message"]["payload"]["nodePath"], "<path>")
        self.assertEqual(records[1]["message"]["message"]["payload"]["listen"], "127.0.0.1:<port>")
        self.assertNotIn("input-secret", json.dumps(records))
        self.assertNotIn("loopback-secret", json.dumps(records))

    def test_probe_ws_rejects_empty_or_non_object_request_batches(self):
        with self.assertRaisesRegex(matrix.MatrixError, "non-empty"):
            matrix.capture_ws_trace("127.0.0.1:8812", [])
        with self.assertRaisesRegex(matrix.MatrixError, "non-empty"):
            matrix.capture_ws_trace("127.0.0.1:8812", ["not-an-object"])

    def test_probe_ws_rejects_response_with_unmatched_request_id(self):
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]
        errors = []

        def serve_wrong_id():
            try:
                connection, _ = server.accept()
                with connection:
                    connection.settimeout(2)
                    head = bytearray()
                    while not head.endswith(b"\r\n\r\n"):
                        head.extend(connection.recv(1024))
                    headers = {}
                    for line in head.decode("ascii").split("\r\n")[1:]:
                        if ":" in line:
                            name, value = line.split(":", 1)
                            headers[name.lower()] = value.strip()
                    accept = matrix.base64.b64encode(
                        __import__("hashlib").sha1((headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()
                    ).decode("ascii")
                    connection.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n").encode("ascii"))
                    first, second = connection.recv(2)
                    size = second & 0x7F
                    if size == 126:
                        size = int.from_bytes(receive_exact(connection, 2), "big")
                    mask = receive_exact(connection, 4)
                    data = receive_exact(connection, size)
                    _ = first
                    decoded = bytes(byte ^ mask[index % 4] for index, byte in enumerate(data))
                    json.loads(decoded)
                    response = json.dumps({"requestId": "wrong", "type": "response"}, separators=(",", ":")).encode()
                    connection.sendall(bytes((0x81, len(response))) + response)
            except BaseException as exc:
                errors.append(exc)

        def receive_exact(connection, size):
            result = bytearray()
            while len(result) < size:
                result.extend(connection.recv(size - len(result)))
            return bytes(result)

        worker = threading.Thread(target=serve_wrong_id, daemon=True)
        worker.start()
        try:
            with self.assertRaisesRegex(matrix.MatrixError, "requestId"):
                matrix.capture_ws_trace(f"127.0.0.1:{port}", [{"type": "demo.request", "requestId": "expected"}], timeout=2)
        finally:
            worker.join(timeout=3)
            server.close()
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])

    def test_upstream_package_version_mismatch_fails_closed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            package = root / "cli"
            package.mkdir()
            (package / "package.json").write_text(
                json.dumps({"name": "@getpaseo/cli", "version": "0.20.0"}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(matrix.MatrixError, "unexpected upstream version"):
                matrix._package_inventory(root)

    def test_help_timeout_error_is_redacted_from_snapshot(self):
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "paseo"
            binary.touch()
            with patch.object(matrix.subprocess, "run", side_effect=matrix.subprocess.TimeoutExpired([str(binary)], 1)):
                returncode, stdout, stderr = matrix._run_help(binary, (), 1)
        self.assertEqual(returncode, 124)
        self.assertEqual(stdout, "")
        self.assertEqual(stderr, "help probe timed out after 1.0s")
        self.assertNotIn(temporary, stderr)

    def test_cli_discovery_records_nonzero_exit_without_stderr(self):
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "paseo"
            binary.write_text(
                "#!/bin/sh\ncase \"$*\" in\n"
                "  *daemon*) echo 'private failure detail' >&2; exit 124 ;;\n"
                "  *project*) echo 'available but not usage' ; exit 0 ;;\n"
                "  *) printf 'Usage: paseo [command]\\n\\nCommands:\\n  daemon  Manage daemon\\n  project  Manage project\\n' ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            binary.chmod(0o700)
            result = matrix.discover_rust_cli(binary, timeout=2, max_seconds=5)
        self.assertEqual(result["page_count"], 1)
        self.assertEqual({tuple(failure["path"]) for failure in result["failures"]}, {("daemon",), ("project",)})
        self.assertTrue(all("private failure detail" not in json.dumps(failure) for failure in result["failures"]))
        self.assertTrue(all("stderr" not in failure for failure in result["failures"]))
        items, repairs = matrix.compare_cli(result, {"available": True, "commands": [], "help_pages": {"pages": []}})
        self.assertEqual(next(item for item in items if item["id"] == "cli:discovery")["status"], "unverified")
        self.assertEqual(repairs, [])

    def test_cli_help_budget_stops_recursion_and_preserves_unverified_paths(self):
        with tempfile.TemporaryDirectory() as temporary:
            upstream = Path(temporary)
            binary = upstream / "cli/bin/paseo"
            binary.parent.mkdir(parents=True)
            binary.write_text("#!/usr/bin/env node\\n", encoding="utf-8")
            with patch.object(matrix, "_run_help") as run_help:
                result = matrix.discover_cli(upstream, max_seconds=-1)
            run_help.assert_not_called()
        self.assertFalse(result["available"])
        self.assertIn("time budget", result["failures"][0]["reason"])

    def test_snapshot_fails_closed_for_missing_upstream(self):


        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaises(matrix.MatrixError):
                matrix.discover_upstream(Path(temporary))

    def test_rust_cli_capture_rejects_executable_replacement(self):
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "paseo"
            binary.write_text(
                "#!/bin/sh\nprintf '# changed\\n' >> \"$0\"\nprintf 'Usage: paseo\\n'\n",
                encoding="utf-8",
            )
            binary.chmod(0o700)
            with self.assertRaisesRegex(matrix.MatrixError, "changed during help capture"):
                matrix.discover_rust_cli(binary, timeout=2, max_seconds=2)

    def test_rust_cli_help_probe_runs_executable_in_isolated_home(self):
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "paseo"
            binary.write_text(
                "#!/bin/sh\nprintf 'Usage: paseo [options]\\n\\nOptions:\\n  --json  Output JSON\\n'\n",
                encoding="utf-8",
            )
            binary.chmod(0o700)
            expected_hash = matrix._sha256(binary)
            result = matrix.discover_rust_cli(binary, timeout=2, max_seconds=2)
        self.assertEqual(result["binary_sha256"], expected_hash)
        self.assertTrue(result["available"])
        self.assertEqual(result["page_count"], 1)
        self.assertEqual(result["pages"][0]["options"][0]["id"], "--json")

    def test_cli_discovery_records_timeout_and_non_help_output_as_failures(self):
        with tempfile.TemporaryDirectory() as temporary:
            binary = Path(temporary) / "paseo"
            binary.write_text(
                "#!/bin/sh\ncase \"$*\" in\n"
                "  *daemon*) exec sleep 2 ;;\n"
                "  *project*) printf 'available but not usage\\n' ;;\n"
                "  *) printf 'Usage: paseo [command]\\n\\nCommands:\\n  daemon  Manage daemon\\n  project  Manage project\\n' ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            binary.chmod(0o700)
            result = matrix.discover_rust_cli(binary, timeout=0.15, max_seconds=5)
        self.assertEqual(result["page_count"], 1)
        self.assertEqual({tuple(failure["path"]) for failure in result["failures"]}, {("daemon",), ("project",)})
        self.assertTrue(all("stderr" not in failure for failure in result["failures"]))
        self.assertTrue(all(failure["reason"] for failure in result["failures"]))
        self.assertTrue(all("available but not usage" not in json.dumps(failure) for failure in result["failures"]))
        items, repairs = matrix.compare_cli(result, {"available": True, "commands": [], "help_pages": {"pages": []}})
        self.assertEqual(next(item for item in items if item["id"] == "cli:discovery")["status"], "unverified")
        self.assertEqual(repairs, [])

    def test_help_execution_uses_a_temporary_home_and_enforces_timeout(self):
        with tempfile.TemporaryDirectory() as temporary:
            upstream = Path(temporary)
            binary = upstream / "cli/bin/paseo"
            binary.parent.mkdir(parents=True)
            binary.write_text("#!/usr/bin/env node\n", encoding="utf-8")
            with patch.object(matrix, "_run_help", return_value=(0, "Usage: paseo\n", "")) as run_help:
                result = matrix.discover_cli(upstream)
            self.assertTrue(result["available"])
            self.assertEqual(result["page_count"], 1)
            run_help.assert_called_once()
            self.assertEqual(run_help.call_args.args[1], ())


if __name__ == "__main__":
    unittest.main()
