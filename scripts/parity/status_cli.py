#!/usr/bin/env python3
"""Compare read-only status and empty host listings with a real v0.21 test worker."""
from __future__ import annotations

from collections import Counter
import hashlib
from pathlib import Path
import shutil
import subprocess
import tempfile

if __package__:
    from . import cli_behavior as cli, list_behavior as lists, matrix as m
else:
    import cli_behavior as cli
    import list_behavior as lists
    import matrix as m

BASE = Path(__file__).resolve().parent
CONTROL = {"type": "session", "message": {"type": "daemon.get_status.request", "requestId": "cli-control"}}
PROJECTION = {"providers": "<worker-list>", "relay": "<disabled>", "tailscale": "<unavailable>",
              "extraListeners": [], "terminalCleanupUnconfirmed": []}
DIAGNOSTICS = {
    1: ("plain", "Error: Unsupported output format: bad\nSupported formats: table, json, yaml\n"),
    2: ("clap", "error: invalid value 'bad' for '--format <FORMAT>'\n  [possible values: table, json, yaml]"
                "\n\nFor more information, try '--help'.\n"),
}


def cases():
    for path in ("status", "daemon.status", "host.ls"):
        words = path.split(".")
        for target in ("home", "host"):
            for variant, args in (("json", ["--json", *words]), ("json-last", [*words, "--json"]),
                                  ("format", ["--format", "json", *words]), ("format-last", [*words, "--format", "json"]),
                                  ("bad-format", [*words, "--format", "bad"])):
                yield {"id": f"cli-case:{path}:{target}-{variant}", "path": path, "target": target,
                       "mode": "live", "variant": variant, "args": args}
        if path != "host.ls":
            for mode in ("stopped", "configured"):
                yield {"id": f"cli-case:{path}:{mode}", "path": path, "target": "home", "mode": mode,
                       "variant": "json", "args": ["--json", *words]}


def config(home):
    return {"version": 1, "daemon": {"listen": str(home / "check.sock")}, "log": {"file": {"path": "check.log"}}}


def vector_hash():
    return hashlib.sha256(m._json_dump([list(cases()), CONTROL, config(Path("<home>"))]).encode()).hexdigest()


def control(ctx, node):
    # Unlike the existing direct RPC suite (includeProviders:false), these
    # real CLI commands use the default status request against offline clients.
    home, endpoint, _, pid = ctx
    cli.verify_listener(home, endpoint, pid)
    lock = m._load_json(home / "paseo.pid")
    credential = (home / "local-credential").read_text(encoding="utf-8").strip()
    if not credential:
        raise m.MatrixError("missing isolated status credential")
    frames = m.capture_ws_trace(f"ws://{endpoint}/ws", [m._probe_hello(credential), CONTROL], isolated=True)
    greeting, response = (frames[i]["message"]["message"] for i in (1, 3))
    payload = response["payload"]
    if (greeting["type"] != "status" or response["type"] != "daemon.get_status.response"
            or payload["requestId"] != CONTROL["message"]["requestId"] or not payload["serverId"]
            or greeting["payload"]["serverId"] != payload["serverId"] or payload["version"] != m.UPSTREAM_VERSION
            or payload["pid"] != pid or payload["nodePath"] != "<path>"
            or not lock["hostname"] or not lock["startedAt"] or lock["startedAt"] != payload["startedAt"]
            or payload["extraListeners"] != [] or payload["terminalCleanupUnconfirmed"] != []
            or payload["relay"]["enabled"] is not False or payload["tailscale"]["state"] != "unavailable"
            or not isinstance(payload["providers"], list) or not payload["providers"]):
        raise m.MatrixError("invalid isolated worker status control")
    # The WS recorder already redacts nodePath. Check the CLI path against the executable used to start this worker.
    return {"<endpoint>": endpoint, "<pid>": pid, "<server>": payload["serverId"], "<node>": str(Path(node).resolve()),
            "<started>": lock["startedAt"], "<machine>": lock["hostname"],
            **{alias: payload[key] for key, alias in PROJECTION.items() if isinstance(alias, str)}}


def template(case):
    if case["path"] == "host.ls":
        return []
    live = case["mode"] == "live"
    if case["target"] == "host":
        fields = {"host": "<endpoint>"}
    else:
        configured = case["mode"] == "configured"
        fields = {"home": "<home>", "configuredListen": "<socket>" if configured else "<default>",
                  "logPath": "<custom-log>" if configured else "<default-log>", "desktopManaged": False,
                  "localDaemon": "running" if live else "stopped", "pid": "<pid>" if live else None,
                  "startedAt": "<started>" if live else None, "listen": "<endpoint>" if live else None,
                  "hostname": "<machine>" if live else None}
    if live:
        fields.update(PROJECTION, serverId="<server>", workerPid="<pid>", daemonNode="<node>",
                      daemonVersion=m.UPSTREAM_VERSION, connectedDaemon="reachable")
    else:
        fields["connectedDaemon"] = "not_probed"
    return fields


def allowed(case, value, side):
    expected = template(case)
    if side == "rust" and isinstance(expected, dict) and isinstance(value, dict):
        if "configuredListen" in expected and value.get("configuredListen") == "<zero>":
            expected["configuredListen"] = "<zero>"
        if case["mode"] == "configured" and value.get("logPath") == "<default-log>":
            expected["logPath"] = "<default-log>"
        if case["mode"] == "live":
            if "terminalCleanupUnconfirmed" not in value:
                expected.pop("terminalCleanupUnconfirmed")
            elif value["terminalCleanupUnconfirmed"] is None:
                expected["terminalCleanupUnconfirmed"] = None
    return m._json_dump(value) == m._json_dump(expected)


def observe(case, result, home, worker, side):
    invalid = m.MatrixError(f"unbound status observation for {case['id']}")
    header = {"id": case["id"], "exit": result.returncode, "code": None}
    if case["variant"] == "bad-format":
        fmt, message = DIAGNOSTICS.get(result.returncode, (None, None))
        if not fmt or result.stderr != message or result.stdout or (side == "node" and result.returncode != 1):
            raise invalid
        return {**header, "format": fmt}
    value = lists.success(result)
    if isinstance(value, dict):
        # These are displayed values only. Only the ephemeral PID listener is ever dialed.
        aliases = {**worker, "<home>": str(home), "<default-log>": str(home / "daemon.log"),
                   "<custom-log>": str(home / "check.log"), "<socket>": str(home / "check.sock"),
                   "<default>": f"127.0.0.1:{m.PRODUCTION_PORT}", "<zero>": "127.0.0.1:0"}
        expected = template(case)
        for key, alias in expected.items() if isinstance(expected, dict) else ():
            if not isinstance(alias, str) or alias not in aliases:
                continue
            options = {"configuredListen": (alias, "<zero>"), "logPath": (alias, "<default-log>")}.get(key, (alias,))
            for token in options:
                if key in value and m._json_dump(value[key]) == m._json_dump(aliases[token]):
                    value[key] = token
                    break
            else:
                raise invalid
    if not allowed(case, value, side):
        raise invalid
    return {**header, "format": "json", "result": value}


def stopped(command, case, home, ctx, cwd):
    home.mkdir(mode=0o700)
    path = home / "config.json"
    configured = case["mode"] == "configured"
    if configured:
        m._write_json(path, config(home))
    env = {**ctx[2], "PASEO_HOME": str(home)}
    try:
        result = subprocess.run([*command, "--home", str(home), *case["args"]], env=env, cwd=cwd,
                                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
    except (OSError, UnicodeError, subprocess.TimeoutExpired):
        raise m.MatrixError("failed to run stopped status") from None
    if set(home.iterdir()) != ({path} if configured else set()) or (configured and path.read_text() != m._json_dump(config(home))):
        raise m.MatrixError("status modified stopped home")
    return result


def capture(upstream, binary, messages):
    upstream = upstream.resolve()
    packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
    entry, node = m._find_cli_bin(upstream), shutil.which("node")
    if not entry or not node or m._package_inventory(upstream) != packages:
        raise m.MatrixError("status oracle unavailable or not pinned")
    traces = {}
    with tempfile.TemporaryDirectory(prefix="rp5l-status-") as tmp:
        root = Path(tmp)
        pinned, build = cli.pin_cli(root, binary, messages)
        cwd = root / "live" / "project"
        with lists.oracle(root / "live", upstream, True) as ctx:
            worker = control(ctx, node)
            for side, command in (("node", [node, str(entry)]), ("rust", [str(pinned)])):
                rows = []
                for i, case in enumerate(cases()):
                    home = ctx[0] if case["mode"] == "live" else root / f"{side}-{i}"
                    result = (lists.run(command, ctx, cwd, case["args"], case["target"]) if case["mode"] == "live"
                              else stopped(command, case, home, ctx, cwd))
                    rows.append(observe(case, result, home, worker, side))
                if control(ctx, node) != worker:
                    raise m.MatrixError("isolated status worker drifted")
                source = build if side == "rust" else dict(side=side, cli_sha256=packages["cli"]["tree_sha256"])
                traces[side] = {"schema_version": 1, "source": {**source, "oracle": cli.ORACLE,
                                "vector_sha256": vector_hash(), "server_sha256": packages["server"]["tree_sha256"]},
                                "records": rows}
        if m._sha256(pinned) != build["cli_sha256"] or m._package_inventory(upstream) != packages:
            raise m.MatrixError("status executable or packages changed")
    return traces


def check_trace(trace, side, packages):
    if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records"}
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
            or not isinstance(trace["records"], list) or len(trace["records"]) != len(list(cases()))):
        raise m.MatrixError("invalid status capture envelope")
    cli.check_source(trace["source"], side, packages, vector_hash())
    for case, row in zip(cases(), trace["records"], strict=True):
        if not isinstance(row, dict) or type(row.get("exit")) is not int:
            raise m.MatrixError("invalid status observation")
        if case["variant"] == "bad-format":
            diag = DIAGNOSTICS.get(row["exit"])
            if not diag or (side == "node" and row["exit"] != 1):
                raise m.MatrixError("invalid status diagnostic")
            expected = {"id": case["id"], "exit": row["exit"], "format": diag[0], "code": None}
        else:
            if not allowed(case, row.get("result"), side):
                raise m.MatrixError("unreviewed or misbound status fields")
            expected = {"id": case["id"], "exit": 0, "format": "json", "code": None, "result": row["result"]}
        if row != expected:
            raise m.MatrixError("invalid or reordered status observation")


ACTIONS = {
    "format": ("args.rs", "Match the unsupported format diagnostic and table/json/yaml hint, with exit 1 instead of 2."),
    "home": ("execute.rs", "Resolve configuredListen and logPath from the selected home's v1 config (or defaults) "
             "without initializing it. Keep actual listen bound to the PID record, not the configured address."),
    "worker": ("execute.rs", "Project terminalCleanupUnconfirmed from daemon.get_status.response when present; "
               "retain the empty array and test both aliases with --host and --home."),
}


def replay(traces):
    packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
    for side in lists.SIDES:
        check_trace(traces[side], side, packages)
    items, repairs, fields = [], {}, Counter()
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in lists.SIDES), strict=True):
        changes = list(m._trace_changes(node, rust))
        category = "match"
        item = {**case, "cli_item_id": "cli:" + case["path"], "upstream": node, "rust": rust, "changes": changes}
        if changes:
            category = "diagnostic_only" if case["variant"] == "bad-format" else "fields_changed"
            paths = [d["path"] for d in changes]
            fields.update(paths)
            groups = [g for g, keys in (("format", ("/exit", "/format")), ("home", ("/result/configuredListen", "/result/logPath")),
                      ("worker", ("/result/terminalCleanupUnconfirmed",))) if any(k in paths for k in keys)]
            # Keep one repair ID per case while retaining both independent actions
            # when the live home differs on local config *and* worker fields.
            rid = "repair:cli-status:" + "-".join(groups)
            item["repair_id"] = rid
            repairs.setdefault(rid, {"id": rid, "item_ids": [], "severity": "medium" if groups == ["format"] else "high",
                "action": " ".join(ACTIONS[g][1] for g in groups),
                "targets": sorted({"crates/paseo-cli/src/" + ACTIONS[g][0] for g in groups}) +
                           ["scripts/tests/test_parity_status_cli.py"]})["item_ids"].append(case["id"])
        items.append({**item, "category": category})
    return {"schema_version": 1, "status": "differences" if repairs else "match",
            "summary": {"cases": len(items), "repair_groups": len(repairs), "differences_by_path": fields,
                        "results": Counter(i["category"] for i in items)},
            "sources": {s: traces[s]["source"] for s in lists.SIDES}, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return replay({s: m._load_json(directory / f"{s}-cli-status.json") for s in lists.SIDES})


if __name__ == "__main__":
    raise SystemExit(cli.paired_main("status", __doc__, capture, replay, report))
