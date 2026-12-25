"""Read-only terminal probes: empty directories and one absent terminal, never a PTY."""
from __future__ import annotations

from typing import Any, Mapping, Sequence

if __package__:
    from . import host_behavior as hosts, workspace_relations as workspace
else:
    import host_behavior as hosts
    import workspace_relations as workspace

LEGACY = "terminals"
OWNED = "terminals-owned"
VECTORS = {
    LEGACY: "fd74360bdc8f2f058b84d3ced4642b0f7d1f84239ded780f1f49f81d03d98532",
    OWNED: "f2f83d13af436fb0aa1f587d5e37d868fb100e770ef1e3665a86d03945bc1d14",
}
MARKERS = {LEGACY: "terminal_vector", OWNED: "terminal_owned_vector"}
CAPABILITIES = {"owned_subscriptions": True}
LIST = "list_terminals_request"
WATCH = "subscribe_terminals_request"
CAPTURE = "capture_terminal_request"
STREAM = "subscribe_terminal_request"
SNAPSHOT = "terminals_changed"
PUBLIC_ERRORS = {"Directory not found", "Terminal not found"}


def reviewed(requests: Sequence[Mapping[str, Any]]) -> str | None:
    try:
        digest = workspace._digest(requests)
        return next((name for name, expected in VECTORS.items() if digest == expected), None)
    except (TypeError, ValueError):
        return None


def reserved(method: Any) -> bool:
    return isinstance(method, str) and (method.startswith(("terminal.", "terminal_"))
                                        or method.endswith(("_terminal_request", "_terminals_request")))


def _directory(request: dict, reply: dict, side: str, owned: bool, issued: set, live: bool) -> dict:
    watch = request["type"] == WATCH
    cwd = request.get("cwd")
    if reply["type"] == "rpc_error":
        if (side != "rust" or cwd not in ("", "rp5l-absent") or (not watch and "workspaceId" in request)):
            raise ValueError("unexpected terminal directory failure")
        return {"requestType": request["type"], "error": "Directory not found", "code": "NOT_FOUND"}
    expected = {"terminals": []}
    payload = reply["payload"]
    # A list omits a blank cwd on Node. A subscription snapshot preserves it.
    if cwd or (cwd == "" and (watch or (side == "rust" and "cwd" in payload))):
        expected["cwd"] = cwd
    if watch and "workspaceId" in request and (owned or (side == "rust" and "workspaceId" in payload)):
        expected["workspaceId"] = request["workspaceId"]
    if watch and owned:
        # Alias by request, not by issuance order: a failed Rust watch must not
        # cause every later successful pair to compare different slot numbers.
        alias = f"<terminal-subscription:{request['requestId'].removeprefix('owned-')}>"
        if live:
            value = payload["subscriptionId"]
            if not isinstance(value, str) or not value.strip() or value.startswith("<") or value in issued:
                raise ValueError("invalid or repeated terminal subscription")
            issued.add(value)
            payload["subscriptionId"] = alias
        expected["subscriptionId"] = alias
    return expected


def check(records: list, side: str, suite: str, *, live: bool = False) -> None:
    """Reject output, slots, unreviewed diagnostics and unbound subscription IDs."""
    info = records[1]["message"]["message"]["payload"]
    hosts.check_identity(info, side, live=live)
    if not all(info["features"][key] is True for key in ("ownedSubscriptions", "terminalCollection", "workspaceTerminals")):
        raise ValueError("terminal features not advertised")
    issued = set()
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        request = sent["message"]["message"]
        method = request["type"]
        reply = received["message"]["message"]
        payload = reply["payload"]
        kind = SNAPSHOT if method == WATCH else method.removesuffix("request") + "response"
        if method in (LIST, WATCH):
            expected = _directory(request, reply, side, suite == OWNED, issued, live)
            if "code" in expected:
                kind = "rpc_error"
        elif method == CAPTURE:
            expected = {"terminalId": request["terminalId"], "lines": [], "totalLines": 0}
            if type(payload["totalLines"]) is not int:
                raise ValueError("invalid empty capture count")
        elif method == STREAM:
            expected = {"terminalId": request["terminalId"], "error": "Terminal not found"}
        else:
            raise ValueError("unreviewed terminal method")
        expected["requestId"] = request["requestId"]
        if received != {"direction": "response", "message": {"type": "session", "message": {
                "type": kind, "payload": expected}}}:
            raise ValueError("unexpected terminal evidence")


def observation(record: Mapping[str, Any]) -> dict:
    payload = record["message"]["message"]["payload"]
    return {key: payload[key] for key in ("cwd", "workspaceId", "subscriptionId", "terminals",
                                          "terminalId", "lines", "totalLines") if key in payload}


def capability_effect(legacy: list, owned: list, changes) -> dict:
    """Compare the same peer with/without ownership, excluding only correlation IDs."""
    if len(owned) != len(legacy):
        raise ValueError("terminal capability control length mismatch")
    delta = {}
    for i in range(2, len(legacy), 2):
        control = legacy[i]["message"]["message"]
        name = control["requestId"]
        if workspace._digest(owned[i]["message"]["message"]) != workspace._digest(
                {**control, "requestId": "owned-" + name}):
            raise ValueError("terminal capability request does not repeat the control")
        fields = [change for change in changes(legacy[i + 1], owned[i + 1])
                  if change["path"] != "/message/message/payload/requestId"]
        if fields:
            delta[name] = fields
    return delta


def repair_action(item: Mapping[str, Any]) -> str:
    if item["rust"]["response_type"] == "rpc_error":
        return ("核对 terminal_collections::Query::parse 的目录存在性检查；对空或不存在的 cwd，"
                "只读列表或订阅首帧应按请求返回空快照而非 NOT_FOUND。不可回退成全局查询，勿放宽创建终端的路径校验。")
    if item["method"] == LIST:
        return ("在 Query::snapshot 区分列表和订阅：列表的空字符串 cwd 不回显，workspaceId 仍优先过滤；"
                "订阅的空字符串 cwd 保留。重放两种 hello。")
    return ("对照 v0.21 owned-subscriptions/index.js 的 legacyMessage；仅对未协商 owned_subscriptions 的 "
            "terminals_changed 移除 workspaceId，保留筛选条件。现代客户端仍须获得 workspaceId 和独立 subscriptionId。")
