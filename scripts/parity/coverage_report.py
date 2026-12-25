#!/usr/bin/env python3
"""Index sampled and unsampled v0.21 requests and commands, without upgrading static verdicts."""
from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
import sys
from typing import Any

if __package__:
    from . import archive_cli, cli_behavior, config_cli, config_paths, history_cli, host_cli, list_behavior
    from . import matrix as m, script_cli, status_cli, terminal_cli, usage_cli
else:
    import archive_cli
    import cli_behavior
    import config_cli
    import config_paths
    import history_cli
    import host_cli
    import list_behavior
    import matrix as m
    import script_cli
    import status_cli
    import terminal_cli
    import usage_cli

BASE = Path(__file__).resolve().parent
KINDS = ("ws_request", "cli_leaf", "cli_group")
PAIRED_CLI = {"cli-lists-report.json": list_behavior, "cli-history-report.json": history_cli,
              "cli-archive-report.json": archive_cli, "cli-status-report.json": status_cli,
              "cli-hosts-report.json": host_cli, "cli-config-report.json": config_cli,
              "cli-terminals-report.json": terminal_cli, "cli-scripts-report.json": script_cli}


def _inventory(contracts: dict, static: dict) -> dict[str, dict]:
    """Include OOS in the denominator; a request suffix is not a callability guarantee."""
    cli = contracts["cli"]
    if (contracts["upstream"]["versions"] != dict.fromkeys(m.PACKAGES, m.UPSTREAM_VERSION)
            or not cli["available"] or cli["failures"] or cli["page_count"] != len(cli["pages"])):
        raise m.MatrixError("incomplete or foreign contract snapshot")
    pages = {tuple(p["path"]): p for p in cli["pages"]}
    requests = [s for s in contracts["ws"]["interfaces"] if s["kind"] == "request"]
    methods = {s["id"]: s for s in requests}
    if (not methods or len(methods) != len(requests) or len(pages) != len(cli["pages"])
            or () not in pages or len(pages) < 2):
        raise m.MatrixError("empty or duplicate inventory")
    rows = {}
    repairs = {r["item_id"]: r["id"] for r in static["repairs"]}
    for category, kind in (("cli", "command"), ("ws", "request")):
        for item in static["categories"][category]:
            if item["kind"] != kind or item["status"] == "extra":
                continue
            key = item["id"]
            if key in rows:
                raise m.MatrixError("duplicate static interface")
            if category == "cli":
                path = tuple(item["path"])
                page = pages.get(path)
                if (not path or not page or key != "cli:" + ".".join(path)
                        or page["usage"] != item["upstream"]):
                    raise m.MatrixError("CLI report does not match snapshot")
                scope = "cli_group" if page["commands"] else "cli_leaf"
            else:
                schema = methods.get(key)
                if (not schema or key != "ws:" + schema["wire"] or item["name"] != schema["wire"]
                        or schema.get("unions") not in (["SessionInboundMessageSchema"], ["SessionOutboundMessageSchema"])
                        or any(schema[k] != item["upstream"].get(k) for k in ("schema", "fields", "sources", "unions"))):
                    raise m.MatrixError("WS report does not match snapshot")
                scope = "ws_request"
            rows[key] = {"kind": scope, "static_status": item["status"], "severity": item["severity"],
                         "sample_ids": []}
            if category == "ws":
                rows[key]["session_union"] = schema["unions"][0]
                rows[key]["top_level_request_id"] = any(f["path"] == "requestId" for f in schema["fields"])
            if key in repairs:
                rows[key]["static_repair_id"] = repairs[key]
    if len(rows) != len(methods) + len(pages) - 1:
        raise m.MatrixError("static report omits an upstream request or command")
    return rows


def _observed_codes(item: dict, is_rpc: bool, codes: dict, retry: list) -> None:
    for side in ("upstream", "rust"):
        observed = item[side]
        if is_rpc:
            fields = observed["error_fields"]
            values = {"payload.code": fields.get("code")}
            if isinstance(fields.get("error"), dict):
                values["payload.error.code"] = fields["error"].get("code")
            flags = {k: fields[k] for k in ("retryable", "retryAfterMs") if k in fields}
            if flags:
                retry.append({"sample_id": item["id"], "side": side, "fields": flags})
        else:
            values = {"cli.code": observed["code"]}
        for location, value in values.items():
            if not value or value == "<redacted>":
                continue
            row = codes.setdefault(value, {"upstream": {}, "rust": {}})
            row[side].setdefault(location, []).append(item["id"])


def _index_samples(rows: dict, reports: dict) -> tuple[dict, list]:
    if set(reports) != {"cli-report.json", *PAIRED_CLI, "rpc-report.json"}:
        raise m.MatrixError("incomplete behavior suite set")
    codes, retry, seen = {}, [], set()
    for name in ("cli-report.json", *PAIRED_CLI, "rpc-report.json"):
        report, is_rpc = reports[name], name == "rpc-report.json"
        paired = PAIRED_CLI.get(name)
        if paired and Counter(item["id"] for item in report["items"]) != Counter(case["id"] for case in paired.cases()):
            raise m.MatrixError(f"{name} samples differ from fixed primary IDs")
        if not report["items"]:
            raise m.MatrixError("missing behavior evidence")
        if not is_rpc and len(report["items"]) != report["summary"]["cases"]:
            raise m.MatrixError("sample count differs from recorded CLI suite")
        links = {}
        for repair in report["repairs"]:
            for sample in ([repair["item_id"]] if is_rpc else repair["item_ids"]):
                if sample in links:
                    raise m.MatrixError("duplicate sample repair")
                links[sample] = repair["id"]
        for item in report["items"]:
            sample = item["id"]
            key = item["ws_item_id" if is_rpc else "cli_item_id"]
            result = item["status" if is_rpc else "category"]
            expected_key = ("ws:" + item["method"] if is_rpc
                            else "cli:" + sample.removeprefix("cli-case:").partition(":")[0])
            if (key not in rows or key != expected_key or sample in seen
                    or is_rpc != (rows[key]["kind"] == "ws_request")):
                raise m.MatrixError("duplicate sample or unknown interface reference")
            seen.add(sample)
            row = rows[key]
            if is_rpc and (row.get("session_union") != "SessionInboundMessageSchema"
                           or not row.get("top_level_request_id")):
                raise m.MatrixError("sample is not a correlated client RPC")
            if paired and any(item[side]["id"] != sample for side in ("upstream", "rust")):
                raise m.MatrixError(f"{name} pair ID mismatch")
            if paired is list_behavior:
                # Count each field once per primary case, even if both F and R differ
                # or a missing B takes precedence in the case's main category.
                fields = {f for names in item["changes"].get("fields", {}).values() for f in names}
                if fields:
                    row.setdefault("sample_field_differences", Counter()).update(fields)
            row["sample_ids"].append(sample)
            row.setdefault("sample_results", Counter())[result] += 1
            repair = links.pop(sample, None)
            if ((result == "match") != (repair is None)
                    or (not is_rpc and repair != item.get("repair_id"))):
                raise m.MatrixError("sample result and repair do not agree")
            if repair and repair not in row.setdefault("behavior_repair_ids", []):
                row["behavior_repair_ids"].append(repair)
            _observed_codes(item, is_rpc, codes, retry)
        if links:
            raise m.MatrixError("repair references unknown sample")
        if is_rpc:
            # A dropped match (e.g. RX) leaves no orphaned repair. Count real
            # requests per suite, never the additional relation witnesses.
            counts = Counter(item["suite"] for item in report["items"])
            declared = {suite["name"]: suite["rpc_requests"] for suite in report["suites"]}
            if counts != declared or len(declared) != len(report["suites"]) or sum(counts.values()) != report["summary"]["requests"]:
                raise m.MatrixError("sample count differs from recorded RPC suites")
    # Archive audit windows reference existing CLI and direct-WS samples. They
    # must never add a request or a second error observation to either index.
    for witness in reports["cli-archive-report.json"]["rechecks"]:
        sample = witness["sample_id"]
        key = "cli:" + sample.split(":")[1]
        direct = witness.get("direct_rpc_id")
        if sample not in rows[key]["sample_ids"] or (direct and direct not in rows["ws:archive_agent_request"]["sample_ids"]):
            raise m.MatrixError("orphaned archive recheck")
        if direct:
            rows[key].setdefault("direct_rpc_comparisons", {})[sample] = direct
    _terminal_references(rows, reports["cli-terminals-report.json"]["items"], reports["rpc-report.json"]["items"])
    _script_references(rows["cli:script.ls"], reports["cli-scripts-report.json"], reports["rpc-report.json"])
    return codes, retry


def usage_oracle() -> dict:
    """Upstream-only witness. Never feed a single CLI trace into the dual-sample index."""
    node = m._load_json(BASE / "traces/node-cli-usage.json")
    usage_cli.check_trace(node, "node", m._load_json(BASE / "contracts.json")["upstream"]["packages"])
    items = [{**case, "cli_item_id": "cli:" + ".".join(case["path"]), "upstream": record}
             for case, record in zip(usage_cli.cases(), node["records"], strict=True)]
    return {"sources": {"node": node["source"]}, "items": items}


def _usage_references(rows: dict, commands: dict, rpcs: dict) -> None:
    """Join the actual ordered reads, not the CLI's synthesized report-not-found error."""
    ws = m.usage
    suite = next((s for s in rpcs["suites"] if s["name"] == ws.SUITE), None)
    direct = [r for r in rpcs["items"] if r["suite"] == ws.SUITE]
    vector = [{"type": "session", "message": {"type": r["method"], "requestId": r["request_id"],
                                               **r["request_fields"]}} for r in direct]
    source = commands["sources"]["node"]
    if (not suite or suite.get("vector_sha256") != ws.VECTOR or not ws.reviewed(vector)
            or suite.get("usage_features", {}).get("upstream", {}).get("usageSources") is not True
            or suite.get("upstream") != source["oracle"] or source["vector_sha256"] != usage_cli.REVIEWED):
        raise m.MatrixError("usage CLI and RPC vectors or feature gate disagree")
    first = {}
    for rpc in direct:
        if rpc["id"] != "rpc:usage:" + rpc["request_id"]:
            raise m.MatrixError("invalid direct usage sample ID")
        if rpc["method"] == ws.LIST:
            # 'after' repeats 'default'. An explicit forceRefresh:false is a distinct query.
            first.setdefault(m._json_dump(rpc["request_fields"]), rpc)
    for case, item in zip(usage_cli.cases(), commands["items"], strict=True):
        node = item["upstream"]
        if (item["cli_item_id"] != "cli:" + ".".join(case["path"])
                or any(item.get(k) != v for k, v in case.items())
                or m._json_dump(node) != m._json_dump(usage_cli.expected(case))):
            raise m.MatrixError("usage CLI invocation, query order or error differs from reviewed case")
        links = []
        for request, completion in zip(node["inbound"], node["completions"], strict=True):
            fields = {k: v for k, v in request.items() if k != "type"}
            rpc = first.get(m._json_dump(fields))
            # Use the server's observed completion, never the CLI's final error.
            reply = {"response_type": completion["type"], "error_fields": {"error": completion["error"]},
                     "reports_field_present": False, "updates_before_completion": 0}
            if not rpc or request["type"] != ws.LIST or m._json_dump(rpc["upstream"]) != m._json_dump(reply):
                raise m.MatrixError("usage query or completion disagrees with direct RPC")
            links.append(rpc["id"])
        if links:
            row = rows.setdefault(item["cli_item_id"], {})
            row.setdefault("usage_rpc_comparisons", {})[item["id"]] = links


def _script_references(row: dict, commands: dict, rpcs: dict) -> None:
    """Join only actual script-list calls. Directory searches are not script reads."""
    ws = m.scripts
    suite = next((s for s in rpcs["suites"] if s["name"] == ws.SUITE), None)
    if (not suite or m._json_dump(commands.get("seed")) != m._json_dump(ws.seed())
            or m._json_dump(suite.get("script_seed")) != m._json_dump(ws.seed())
            or suite.get("management_gate", {}).get("upstream", {}).get(ws.FEATURE) is not True):
        raise m.MatrixError("script CLI and RPC fixtures or feature gate disagree")
    direct = {}
    for rpc in rpcs["items"]:
        if rpc["suite"] == ws.SUITE and rpc["request_id"] != "after":
            key = rpc["request_fields"]["workspaceId"]
            if (key in direct or rpc["method"] != ws.LIST or rpc["upstream"]["workspaceId"] != key
                    or rpc["upstream"]["response_type"] != ws.REPLY or rpc["request_fields"] != {"workspaceId": key}):
                raise m.MatrixError("invalid direct script workspace")
            direct[key] = rpc
    for item in commands["items"]:
        node = item["upstream"]
        queries = node["inbound"]
        if m._json_dump(queries) != m._json_dump(script_cli.expected(item)["inbound"]):
            raise m.MatrixError("script query differs from reviewed sequence")
        if not queries or queries[-1]["type"] != ws.LIST:
            continue
        rpc = direct.get(queries[-1]["workspaceId"])
        if not rpc:
            raise m.MatrixError("missing direct script list query")
        reply = rpc["upstream"]
        error = reply["error_fields"]["error"]
        if error is None:
            agrees = node["exit"] == 0 and m._json_dump(node["output"]) == m._json_dump(reply["scripts"])
        else:
            agrees = (node["exit"] == 1 and node["code"] == "WORKSPACE_SCRIPT_LIST_FAILED"
                      and error == ws.MISSING and reply["scripts"] == [] and "output" not in node
                      and node["message"] == "Failed to list workspace scripts: " + error)
        if not agrees:
            raise m.MatrixError("script CLI result disagrees with direct script reply")
        row.setdefault("script_rpc_comparisons", {})[item["id"]] = rpc["id"]


def _terminal_references(rows: dict, commands: list, rpcs: list) -> None:
    """Link observed list filters and the separate absent-ID contrast, never new requests."""
    ws = m.terminals
    direct = {r["request_id"]: r for r in rpcs if r["suite"] == ws.LEGACY}
    # list-after repeats list-all; always cite the initial, unfiltered read.
    lists = {m._json_dump(r["request_fields"]): r["id"] for name, r in direct.items()
             if r["method"] == ws.LIST and name != "list-after"}
    for item in commands:
        sample, row = item["id"], rows[item["cli_item_id"]]
        queries = item["upstream"]["inbound"]
        if queries != terminal_cli.expected(item)["inbound"]:
            raise m.MatrixError("terminal query differs from reviewed filters")
        if not queries:
            continue
        fields = {k: v for k, v in queries[0].items() if k != "type"}
        if fields.get("cwd") != terminal_cli.CWD and fields.get("workspaceId") != "":
            match = lists.get(m._json_dump(fields))
            if not match:
                raise m.MatrixError("no matching direct terminal list query")
            row.setdefault("list_rpc_comparisons", {})[sample] = match
        if item["path"] == ["terminal", "capture"] and item["variant"] == "absent":
            # CLI lookup failed before capture. Direct WS accepted the same
            # missing ID and returned no lines; it wasn't called by the CLI.
            ref = direct.get("capture-default")
            if (not ref or ref["method"] != ws.CAPTURE or ref["request_fields"] != {"terminalId": item["args"][0]}
                    or item["upstream"]["code"] != "TERMINAL_NOT_FOUND" or ref["upstream"].get("lines") != []):
                raise m.MatrixError("invalid direct terminal capture contrast")
            row.setdefault("capture_rpc_contrasts", {})[sample] = ref["id"]


def _link_codes(codes: dict, contracts: dict, static: dict) -> None:
    """Compare identical fields on identical samples, independently of static name hits."""
    errors = static["categories"]["errors"]
    rust = {row["code"]: row["rust"]["sources"] for row in errors if row.get("rust")}
    expected, _ = m.compare_errors(contracts["errors"], m._error_catalog(rust, "rust"))
    if expected != errors:
        raise m.MatrixError("static error report does not match the error inventory")
    by_code = {item["code"]: item for item in errors}
    for code, observed in codes.items():
        row = by_code.get(code, {})
        if row:
            observed["static_id"] = row["id"]
            observed["static_status"] = row["status"]
        if observed["upstream"] and row.get("upstream"):
            sites = [s for s in row["upstream"]["sources"] if s.get("syntax", "").startswith("throw new ")]
            if sites:
                observed["upstream_throw_sites"] = sites
            replies = [s for s in row["upstream"]["sources"] if s.get("syntax") == "rpc_error.payload.code"]
            if replies:
                observed["upstream_reply_sites"] = replies
        if code == "ENOENT":
            # The CLI can forward a platform code without naming it in the bundle.
            # Limit this hint to the two reviewed absent-file cases, not all ENOENTs.
            cases = sorted(set(observed["upstream"].get("cli.code", ())) & {
                "cli-case:send:absent-file", "cli-case:agent.send:absent-file"})
            fallback = by_code.get("PROMPT_FILE_READ_ERROR", {}).get("upstream") or {}
            hints = [{"path": s["path"], **s["forwarder"], "fallback": fallback["id"], "sample_ids": cases}
                     for s in fallback.get("sources", []) if cases and "forwarder" in s]
            if hints:
                observed["upstream_forwarding_candidates"] = hints
        if observed["rust"] and code in rust:
            # Candidate locations only. A code can originate in more than one crate.
            observed["rust_literal_sources"] = rust[code]
        observed["missing_static_sources"] = [side for side in ("upstream", "rust")
                                              if observed[side] and not row.get(side)]
        pairs = {}
        for field, samples in observed["upstream"].items():
            common = set(samples).intersection(observed["rust"].get(field, []))
            if common:
                pairs[field] = sorted(common)
        observed["paired_samples_by_field"] = pairs


def _unsampled_class(row: dict) -> str:
    """Partition gaps, not safety/permission to call an interface."""
    if row["static_status"] == "oos":
        return "static_oos"
    if row["kind"] != "ws_request":
        return "in_scope"
    if row["session_union"] == "SessionOutboundMessageSchema":
        return "server_to_client"
    return "correlated_client" if row["top_level_request_id"] else "no_request_id"


def build() -> dict[str, Any]:
    contracts = m._load_json(BASE / "contracts.json")
    static = m._load_json(BASE / "report.json")
    rows = _inventory(contracts, static)
    traces = BASE / "traces"
    reports = {"cli-report.json": cli_behavior.report(traces)}
    for name, suite in PAIRED_CLI.items():
        reports[name] = (suite.report(traces, reports["cli-report.json"]) if suite is archive_cli else suite.report(traces))
    reports["rpc-report.json"] = m.build_rpc_report(traces)
    for name, replay in reports.items():
        try:
            saved = (BASE / name).read_bytes()
        except OSError as exc:
            raise m.MatrixError(f"cannot read behavior report: {name}") from exc
        if m._json_dump(replay).encode("utf-8") != saved:
            raise m.MatrixError(f"{name} is stale; replay the checked-in traces first")
    codes, retry = _index_samples(rows, reports)
    _link_codes(codes, contracts, static)
    summary, unsampled = {}, {}
    for kind in KINDS:
        group = [row for row in rows.values() if row["kind"] == kind]
        sampled = [row for row in group if row["sample_ids"]]
        unsampled[kind] = Counter(_unsampled_class(row) for row in group if not row["sample_ids"])
        summary[kind] = {"inventory": len(group), "sampled": len(sampled), "unsampled": len(group) - len(sampled),
                         "samples": sum(len(row["sample_ids"]) for row in group),
                         "static_oos": sum(row["static_status"] == "oos" for row in group)}
    return {
        "schema_version": 1, "upstream_version": m.UPSTREAM_VERSION, "summary": summary,
        "inputs_sha256": {name: m._sha256(BASE / name) for name in
                          ("contracts.json", "report.json", "config-paths.json", *reports)},
        "persisted_config": config_paths.index(m._load_json(BASE / "config-paths.json"), contracts,
                                               reports["cli-config-report.json"], reports["rpc-report.json"]),
        "interfaces": rows, "observed_codes": codes, "rpc_retry_fields": retry,
        "unsampled_breakdown": unsampled,
        "static_cli_matches_with_differences": sorted(
            key for key, row in rows.items() if row["kind"] == "cli_leaf"
            and row["static_status"] == "match" and row.get("behavior_repair_ids")),
        "unsampled_critical": sorted(key for key, row in rows.items()
                                       if row["severity"] == "critical" and not row["sample_ids"]),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=BASE / "coverage-report.json")
    args = parser.parse_args()
    try:
        result = build()
        m._write_json(args.output, result)
        print(m._json_dump(result["summary"]), end="")
        return 0  # Successful indexing, never a compatibility verdict.
    except (m.MatrixError, OSError, KeyError, TypeError, ValueError) as exc:
        print(f"coverage error: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
