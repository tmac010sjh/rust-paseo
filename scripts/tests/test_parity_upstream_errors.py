#!/usr/bin/env python3
"""Provenance for the observed v0.21 cursor, label and file-read codes."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import coverage_report, matrix, upstream_errors
finally:
    sys.path.pop(0)


class UpstreamErrorTests(unittest.TestCase):
    def test_scan_is_scoped_to_reviewed_server_files_and_direct_arguments(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            session, service = upstream_errors.SERVER_FILES
            for relative in (session, service):
                (root / relative).parent.mkdir(parents=True, exist_ok=True)
            (root / session).write_text('''\
class Sample {
    async fetchTest(request) {
        /*
        throw new SessionRequestError("in_comment", error.message);
        */
        const text = `
        throw new SessionRequestError("in_text", error.message);
        `;
        // throw new SessionRequestError("single_comment", error.message);
        throw new SessionRequestError(request.code ?? "dynamic_fallback", "text");
        throw new SessionRequestError("partial" + suffix, "text");
        throw new WorkspaceLabelError("wrong_module", "text");
        throw new SessionRequestError(
            "cursor_a", error.message);
    }
    readAnother() {
        throw new SessionRequestError('cursor_a', "text");
    }
}
''')
            (root / service).write_text('function resolveName() {\n    throw new WorkspaceLabelError("empty_label", message);\n}')
            ui = root / "server/dist/server/web-ui/bundle.js"
            ui.parent.mkdir(parents=True)
            ui.write_text('throw new SessionRequestError("from_ui", message);')
            codes = matrix._upstream_error_codes(root)
            self.assertEqual(set(codes), {"cursor_a", "empty_label"})
            self.assertEqual([(r["line"], r["scope"]) for r in codes["cursor_a"]], [(14, "fetchTest"), (17, "readAnother")])
            self.assertEqual(codes["empty_label"], [{"path": service, "line": 2, "scope": "resolveName",
                                                     "syntax": "throw new WorkspaceLabelError"}])
            (root / service).unlink()
            with self.assertRaises(matrix.MatrixError):
                matrix._upstream_error_codes(root)

    def test_reply_codes_require_an_actual_rpc_envelope_and_fixed_guard(self):
        template = '''\
    async handleExample(msg) {
        this.emit({
            type: "rpc_error",
            payload: {
                requestId,
                requestType: msg.type,
                error: message,
                code: error instanceof ExampleError ? error.code : "example_failed",
            },
        });
    }
'''
        def scan(text, path=upstream_errors.SESSION):
            return list(upstream_errors.server_literals(path, text))

        result, = scan(template)
        self.assertEqual(result, ("example_failed", {"line": 8, "path": upstream_errors.SESSION,
                                                   "syntax": "rpc_error.payload.code", "scope": "handleExample",
                                                   "fallback_unless": "ExampleError"}))
        direct = template.replace("error instanceof ExampleError ? error.code : ", "")
        self.assertNotIn("fallback_unless", scan(direct)[0][1])
        self.assertFalse(scan(direct, next(k for k in upstream_errors.SERVER_FILES if k != upstream_errors.SESSION)))
        for old, new in (("error.code", "another.code"), ("error.code", "error.other"), ("rpc_error", "status"),
                         ("this.emit", "logger.emit"), ("payload:", "details:"), ("requestId,", ""),
                         ('"example_failed",', '"example_failed" + suffix,'), ("code:", "other:")):
            with self.subTest(old=old, new=new):
                self.assertFalse(scan(template.replace(old, new)))
        self.assertFalse(scan('/*\n' + direct + '*/\nconst x = `\n' + direct + '`;'))

    def test_reply_sites_are_not_throw_sites_or_automatic_retry_evidence(self):
        codes = matrix._load_json(BASE / "coverage-report.json")["observed_codes"]
        report = matrix._load_json(BASE / "report.json")
        repairs = {r["item_id"]: r for r in report["repairs"]}
        for code, line, scope, fallback in (("handler_error", 1685, "handleRequest", None),
                                             ("agent_refresh_failed", 4128, "handleRefreshAgentRequest", "WorktreeRequestError")):
            row = codes[code]
            self.assertNotIn("upstream_throw_sites", row)
            site, = row["upstream_reply_sites"]
            self.assertEqual((site["line"], site["scope"], site.get("fallback_unless")), (line, scope, fallback))
            self.assertEqual(row["static_status"], "missing")
            self.assertEqual(row["paired_samples_by_field"], {})
            self.assertIn("scripts/tests/test_parity_agent_missing.py", repairs[row["static_id"]]["targets"])
        for code in ("agent_resume_failed", "project_list_failed", "project_suggestions_failed"):
            self.assertNotIn(code, codes)

    def test_forwarding_requires_read_call_catch_binding_and_exact_fallback_token(self):
        text = ('import{readFile as io}from"node:fs/promises";\nconst unrelated="PROMPT_FILE_READ_ERROR";'
                'async function read(t){let x=t.promptFile?.trim();if(!x)throw{message:"Usage: paseo agent send ..."};'
                'try{return await io(resolve(x),"utf8")}catch(err){if(err&&typeof err=="object"&&"code"in err)throw err;'
                'throw{code:"PROMPT_FILE_READ_ERROR"}}}')
        matches = upstream_errors.prompt_forwarders(text)
        self.assertEqual(list(matches), [text.rindex('"PROMPT_FILE_READ_ERROR"')])
        location = next(iter(matches.values()))
        self.assertEqual(location["line"], 2)
        self.assertEqual(location["column"], text.splitlines()[1].index("io(resolve") + 1)
        for before, after in (("node:fs/promises", "other"), ("agent send", "agent run"), ("resolve(x)", "resolve(y)"),
                              ("await io", "await other"), ('"code"in err', '"code"in other'),
                              ("throw err;", "throw other;"), ("throw{code:", "return{code:")):
            with self.subTest(before=before):
                self.assertEqual(upstream_errors.prompt_forwarders(text.replace(before, after)), {})

    def test_real_upstream_files_match_contract_hashes_and_reproduce_error_inventory(self):
        snapshot = matrix._load_json(BASE / "contracts.json")
        self.assertEqual(snapshot["extractor"], matrix.EXTRACTOR_VERSION)
        sources = {f["path"]: f["sha256"] for package in snapshot["upstream"]["packages"].values()
                   for f in package["files"]}
        codes = matrix._upstream_error_codes(matrix.DEFAULT_UPSTREAM)
        self.assertEqual(len(codes), 234)
        self.assertTrue(snapshot["errors"] == matrix._error_catalog(codes, "upstream"), "upstream error inventory drift")
        self.assertNotIn("ENOENT", codes)
        selected = [s for rows in codes.values() for s in rows if "syntax" in s or "forwarder" in s]
        self.assertEqual(len(selected), 19)
        self.assertEqual([s["line"] for s in codes["agent_resume_failed"]], [3939, 4001])
        self.assertEqual(codes["project_suggestions_failed"][0]["fallback_unless"], "ProjectSuggestionsRequestError")
        for path in {s["path"] for s in selected}:
            self.assertEqual(matrix._sha256(matrix.DEFAULT_UPSTREAM / path), sources[path])
        self.assertEqual([site["scope"] for site in codes["invalid_cursor"]],
                         ["queryFetchAgents", "decodeAgentCursor", "listFetchWorkspacesEntries"])

    def test_observed_sources_dont_imply_equivalence_or_invent_an_enoent_literal(self):
        codes = matrix._load_json(BASE / "coverage-report.json")["observed_codes"]
        report = matrix._load_json(BASE / "report.json")
        repairs = {r["item_id"]: r for r in report["repairs"]}
        for code, line, scope in (("label_name_empty", 223, "requireName"), ("workspace_not_found", 41, "setAssignment"),
                                  ("label_not_found", 88, "update"), ("label_name_taken", 93, "update")):
            row = codes[code]
            self.assertEqual(row["static_status"], "missing")
            self.assertEqual(row["missing_static_sources"], [])  # Only Node emitted this code.
            self.assertEqual(row["paired_samples_by_field"], {})
            self.assertEqual([(s["line"], s["scope"]) for s in row["upstream_throw_sites"]], [(line, scope)])
            repair = repairs[row["static_id"]]
            self.assertIn("scripts/tests/test_parity_labels.py", repair["targets"])
            self.assertIn(code, repair["action"])
        row = codes["ENOENT"]
        self.assertNotIn("upstream_throw_sites", row)
        self.assertNotIn("static_id", row)
        self.assertEqual(row["missing_static_sources"], ["upstream"])
        hint, = row["upstream_forwarding_candidates"]
        self.assertEqual(hint["fallback"], "error:PROMPT_FILE_READ_ERROR")
        self.assertEqual(hint["sample_ids"], sorted(row["upstream"]["cli.code"]))
        self.assertEqual((hint["line"], hint["column"]), (2, 2147))
        source = matrix._read_text(matrix.DEFAULT_UPSTREAM / hint["path"])
        self.assertNotIn("ENOENT", source)
        self.assertNotIn("error:invalid_cursor", repairs)
        unrelated = {"ENOENT": {"upstream": {"cli.code": ["cli-case:unrelated"],
                                               "payload.code": ["cli-case:send:absent-file"]}, "rust": {}}}
        coverage_report._link_codes(unrelated, matrix._load_json(BASE / "contracts.json"), report)
        self.assertNotIn("upstream_forwarding_candidates", unrelated["ENOENT"])
        self.assertNotIn("/home/", json.dumps(codes))
