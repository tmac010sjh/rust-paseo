"""Fixed, read-only script status fixture shared by the CLI and direct WS probes."""
from __future__ import annotations

import json

if __package__:
    from . import host_behavior as hosts, workspace_relations as workspace
else:
    import host_behavior as hosts
    import workspace_relations as workspace

SUITE = "scripts"
LIST = "workspace.script.list.request"
REPLY = "workspace.script.list.response"
MISSING = "Workspace not found: rp5l-absent"
CONFIG_SHA256 = "c5f85374efd10da69406609767b9d01b84da564b5c7d5e3563c603003d22d515"
FEATURE = "workspaceScriptManagement"
VECTOR = "38e9eb4832310c5a0dfec07e368a731ba8c4bbbe2478be008bf14d314bde4aca"
# The command path does not exist. No setup, service launch or port binding.
CONFIG = {"scripts": {"task10": {"command": "./rp5l-disabled"},
                      "task2": {"type": "service", "command": "./rp5l-disabled", "port": 43210}}}
SNAPSHOT = [{"scriptName": name, "hostname": name, "type": kind, "port": port,
             "lifecycle": "stopped", "health": None, "terminalId": None, "exitCode": None,
             "localProxyUrl": None, "publicProxyUrl": None, "proxyUrl": None, "tunnel": None}
            for name, kind, port in (("task2", "service", 43210), ("task10", "script", None))]


def seed():
    return {"registry": workspace.evidence(), "config": "A1", "config_sha256": CONFIG_SHA256}


def prepare(root, home, kind):
    if workspace._digest(CONFIG) != CONFIG_SHA256:
        raise ValueError("unreviewed script configuration")
    workspace.prepare(root, home, kind)
    path = root / "registry" / "A" / "A1" / "paseo.json"
    with path.open("x", encoding="utf-8") as stream:
        json.dump(CONFIG, stream, indent=2, sort_keys=True, allow_nan=False)
        stream.write("\n")
    return path


def reviewed(requests):
    try:
        return workspace._digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def reserved(method):
    return isinstance(method, str) and (method.startswith("workspace.script.") or method == "start_workspace_script_request")


def feature(records):
    features = records[1]["message"]["message"]["payload"]["features"]
    return {FEATURE: features[FEATURE]} if FEATURE in features else {}


def check(records, side, *, live=False):
    info = records[1]["message"]["message"]["payload"]
    if not isinstance(info["features"], dict) or (live and info["serverId"] != workspace.SERVER):
        raise ValueError("unexpected script registry or feature map")
    hosts.check_identity(info, side, live=live)
    flags = feature(records)
    if flags and type(flags[FEATURE]) is not bool:
        raise ValueError("invalid script management gate")
    if side == "node" and flags.get(FEATURE) is not True:
        raise ValueError("upstream no longer advertises script management")
    first = None
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        request = sent["message"]["message"]
        key = request["workspaceId"]
        def response(scripts, error):
            payload = {"workspaceId": key, "requestId": request["requestId"], "scripts": scripts, "error": error}
            return {"direction": "response", "message": {"type": "session",
                    "message": {"type": REPLY, "payload": payload}}}

        # Only the observed no-policy Rust fallback and the exact Node projection
        # are reviewable. A running process, URL or new field is not publishable.
        expected = response(SNAPSHOT if key == "A1" else [], MISSING if key == "rp5l-absent" else None)
        actual = workspace._digest(received)
        if actual != workspace._digest(expected) and (side != "rust" or actual != workspace._digest(response([], None))):
            raise ValueError("unexpected script projection")
        if key == "A1":
            snapshot = received["message"]["message"]["payload"]["scripts"]
            if first is not None and first != snapshot:
                raise ValueError("script projection changed on recheck")
            first = snapshot


def repair_action(item):
    if item["request_fields"]["workspaceId"] == "rp5l-absent":
        return ("在 workspace_scripts::route 的空策略快捷返回前校验权限与工作区存在性；不存在时保留类型化响应、"
                "scripts:[] 和 Workspace not found: <id>，不能按空成功处理。")
    return ("在 workspace_scripts::route 分离配置状态读取与可执行服务授权；从可读工作区的 paseo.json 投影停机状态，"
            "按名称数字排序，保留服务端口及 null 字段。复查 configured/after，不执行命令、不放宽启动或隧道权限，"
            "不可仅为列表开启 workspaceScriptManagement。")
