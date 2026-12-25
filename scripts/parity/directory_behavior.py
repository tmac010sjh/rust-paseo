"""Read-only directory probes over one synthetic project and closed Agent records."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Sequence


LIST = "fetch_agents_request"
HISTORY = "fetch_agent_history_request"
WORKSPACE = "ws_rp5l_directory"
PROJECT = "prj_000000005029"
AGENTS = tuple(f"00000000-0000-4000-8000-00000000529{i}" for i in range(1, 6))
ROOT = "<project>"
CAPABLE = "directory-capable"
CAPABILITIES = {"background_agents": True}
VECTORS = {
    "directory": "08607739f65149063af3db77a925f772b8d190f488fecacf9ee8ac3467c7d3b5",
    CAPABLE: "82d7a99bcabc715a9e6ef6960b5404f52da3d3522d8ec692f1d81223c989684a",
}
# Opaque cursors are literal outputs of an initial Node pass over this fixed seed.
# Replay the same bytes on Rust, even if it emits another encoding or lacks history.
ORIGINS = {
    "dir-first-next": "dir-first", "dir-first-sort-change": "dir-first",
    "dir-by-title-next": "dir-by-title", "dir-attention-next": "dir-attention",
    "dir-notes-next": "dir-notes", "dir-notes-query-change": "dir-notes",
    "past-first-next": "past-first", "past-notes-next": "past-notes",
}


def _digest(value: Any) -> str:
    canonical = json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
    return hashlib.sha256(canonical.encode()).hexdigest()


def reviewed(requests: Sequence[Mapping[str, Any]]) -> str | None:
    try:
        digest = _digest(requests)
        return next((name for name, expected in VECTORS.items() if expected == digest), None)
    except (TypeError, ValueError):
        return None


def _seed(path: str = ROOT) -> dict[str, Any]:
    def time(second: int) -> str:
        return f"2026-01-01T00:00:{second:02d}.000Z"

    common = {"projectId": PROJECT, "createdAt": time(0), "updatedAt": time(0), "archivedAt": None}
    project = {**common, "kind": "non_git", "displayName": "project", "rootPath": path,
               "projectKey": "rp5l-directory"}
    workspace = {**common, "workspaceId": WORKSPACE, "kind": "directory", "displayName": "project", "cwd": path}
    # The child and its parent tie on updatedAt, but not title or createdAt.
    agents = [
        {"id": agent_id, "title": title, "provider": "claude", "cwd": path, "workspaceId": WORKSPACE,
         "createdAt": time(i), "updatedAt": time(updated), "lastStatus": "closed", "resumeOnStartup": False,
         "labels": {"group": group}, "metadata": {}}
        for i, (agent_id, (title, updated, group)) in enumerate(zip(AGENTS, (
            ("Zulu note", 10, "red"), ("Alpha note", 20, "blue"), ("Bravo task", 20, "red"),
            ("Delta note", 30, "red"), ("Echo job", 40, "blue"),
        ), strict=True), 1)
    ]
    agents[0].update(requiresAttention=True, attentionReason="finished", attentionTimestamp=time(10))
    agents[2]["labels"]["paseo.parent-agent-id"] = AGENTS[1]
    agents[3]["archivedAt"] = time(31)
    agents[4]["background"] = True
    return {"projects": [project], "workspaces": [workspace], "agents": agents}


def evidence() -> dict[str, Any]:
    return {"sha256": _digest(_seed()), "agent_ids": list(AGENTS), "workspace_id": WORKSPACE,
            "project_id": PROJECT, "status": "closed"}


def prepare(root: Path, home: Path, kind: str) -> None:
    """Both readers support the same on-disk registry arrays and per-agent JSON."""
    if home != {"Node": root / "node-home" / ".paseo", "Rust": root / "rust-home"}.get(kind):
        raise ValueError("invalid directory seed home")
    if kind == "Node":
        home.parent.mkdir(mode=0o700)
    home.mkdir(mode=0o700)
    for name in ("agents", "projects"):
        (home / name).mkdir(mode=0o700)
    seed = _seed(str(root / "project"))
    for name in ("projects", "workspaces"):
        with (home / "projects" / f"{name}.json").open("x", encoding="utf-8") as stream:
            json.dump(seed[name], stream)
    for agent in seed["agents"]:
        with (home / "agents" / f"{agent['id']}.json").open("x", encoding="utf-8") as stream:
            json.dump(agent, stream)


def is_seeded_page(message: Mapping[str, Any]) -> bool:
    """Fixed creation/update/archive times determine the ordering and cursor."""
    return (message.get("type") in ("fetch_agents_response", "fetch_agent_history_response")
            and isinstance(message.get("payload"), Mapping)
            and str(message["payload"].get("requestId")).startswith(("dir-", "past-")))


def _valid_page(payload: Mapping[str, Any]) -> bool:
    entries, page = payload.get("entries"), payload.get("pageInfo")
    if not isinstance(entries, list) or not isinstance(page, Mapping) or type(page.get("hasMore")) is not bool:
        return False
    if "totalCount" in page and (type(page["totalCount"]) is not int or page["totalCount"] < 0):
        return False
    for field in ("nextCursor", "prevCursor"):
        value = page.get(field, ...)
        if value is not None and not (isinstance(value, str) and 0 < len(value) <= 1024):
            return False
    if page["hasMore"] != (page["nextCursor"] is not None):
        return False
    seen = set()
    for entry in entries:
        if not isinstance(entry, Mapping) or not isinstance(entry.get("project"), Mapping):
            return False
        agent = entry.get("agent")
        if (not isinstance(agent, Mapping) or agent.get("id") not in AGENTS or agent["id"] in seen
                or agent.get("status") != "closed" or agent.get("workspaceId") != WORKSPACE):
            return False
        seen.add(agent["id"])
    return True


def valid_directory(records: Sequence[Mapping[str, Any]], side: str) -> bool:
    """Check the seed was visible and every source cursor was really issued by Node."""
    pages = {}
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        request = sent["message"]["message"]
        message = received["message"]["message"]
        payload = message["payload"]
        request_id = request["requestId"]
        origin = ORIGINS.get(request_id)
        if origin and side == "node":
            cursor = pages.get(origin, {}).get("pageInfo", {}).get("nextCursor")
            if not cursor or cursor != request["page"]["cursor"]:
                return False
        if message["type"] == "rpc_error":
            if not isinstance(payload.get("code"), str) or "entries" in payload or "pageInfo" in payload:
                return False
            continue
        if not _valid_page(payload):
            return False
        pages[request_id] = payload
    return bool(pages.get("dir-all", {}).get("entries"))


def _page(payload: Mapping[str, Any]) -> dict[str, Any]:
    page = payload["pageInfo"]
    # Keep cursor bytes in the trace only. Never echo title/search strings in the report.
    return {"ordered_ids": [row["agent"]["id"] for row in payload["entries"]],
            "hasMore": page["hasMore"], "has_prev_cursor": page["prevCursor"] is not None,
            **({"totalCount": page["totalCount"]} if "totalCount" in page else {})}


def add_evidence(item: dict[str, Any], left: Sequence[Mapping[str, Any]], right: Sequence[Mapping[str, Any]],
                 issued: dict[str, str]) -> None:
    index = item["response_index"]
    a, b = (records[index]["message"]["message"]["payload"] for records in (left, right))
    for key, payload in (("upstream", a), ("rust", b)):
        if "entries" in payload:
            item[key]["page"] = _page(payload)
    request_id = item["request_id"]
    facts: dict[str, Any] = {}
    if origin := ORIGINS.get(request_id):
        cursor = left[index - 1]["message"]["message"]["page"]["cursor"]
        facts["cursor_from"] = {"node_request_id": origin,
                                "also_issued_by_rust": issued[origin] == cursor if origin in issued else None}
    if "entries" in b and b["pageInfo"]["nextCursor"] is not None:
        issued[request_id] = b["pageInfo"]["nextCursor"]
    if "entries" in a and "entries" in b:
        facts["ordered_ids_match"] = item["upstream"]["page"]["ordered_ids"] == item["rust"]["page"]["ordered_ids"]
        facts["page_info_match"] = _digest(a["pageInfo"]) == _digest(b["pageInfo"])
        facts["subscription_id_match"] = ("subscriptionId" in a, a.get("subscriptionId")) == (
            "subscriptionId" in b, b.get("subscriptionId"))
        # An extra row at index zero shifts every positional diff. Compare common rows by ID too.
        x, y = ({e["agent"]["id"]: e for e in payload["entries"]} for payload in (a, b))
        common = x.keys() & y.keys()
        facts["common_entries"] = len(common)
        for field in ("agent", "project"):
            facts[f"matching_{field}s"] = sum(_digest(x[k][field]) == _digest(y[k][field]) for k in common)
    if facts:
        item["directory"] = facts


def summary(items: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    pages = [item["directory"] for item in items if "page_info_match" in item.get("directory", {})]
    return {"paired_pages": len(pages),
            "matching_order_and_page_info": sum(p["ordered_ids_match"] and p["page_info_match"] for p in pages),
            "matching_subscription_ids": sum(p["subscription_id_match"] for p in pages),
            **{key: sum(p[key] for p in pages) for key in ("common_entries", "matching_agents", "matching_projects")}}


def capability_effect(control: Sequence[Mapping[str, Any]], capable: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Only compare membership on literal request pairs with typed pages on both connections."""
    baseline = {row["message"]["message"]["requestId"]: (row, reply)
                for row, reply in zip(control[2::2], control[3::2], strict=True)}
    effects = {}
    for sent, reply in zip(capable[2::2], capable[3::2], strict=True):
        name = sent["message"]["message"]["requestId"]
        if name not in baseline or _digest(baseline[name][0]) != _digest(sent):
            raise ValueError("unpaired directory request")
        old, new = (record["message"]["message"]["payload"] for record in (baseline[name][1], reply))
        if "entries" not in old or "entries" not in new:
            effects[name] = None
            continue
        before, after = (_page(p)["ordered_ids"] for p in (old, new))
        effects[name] = {"added": [k for k in after if k not in before],
                         "removed": [k for k in before if k not in after]}
    return effects


def repair_action(item: Mapping[str, Any]) -> str:
    if item["method"] == HISTORY:
        if item["request_id"] == "past-invalid":
            return "接入历史查询后按列表分页规则校验坏游标，返回 rpc_error/invalid_cursor 和原 requestType，而非通用不支持。"
        return ("接入只读 fetch_agent_history_request；复用授权和项目归属，默认包含归档，支持显式关闭、archivedOnly、"
                "按标题/项目搜索与排序翻页；指定 workspaceId 时只搜索标题。核对 pageInfo 无 totalCount，勿恢复 Provider。")
    facts = item.get("directory", {})
    actions = []
    if item["suite"] == "directory" and item["request_id"] in ("dir-background", "dir-background-filter"):
        actions.append("核对 hello 未声明 background_agents 时的可见性：两处 includeBackground 均不得让后台 Agent 进入列表或 totalCount。")
    if facts.get("subscription_id_match") is False:
        actions.append("未请求订阅时省略 subscriptionId，而非 null。")
    if facts.get("common_entries", 0) > facts.get("matching_agents", 0):
        actions.append("按 ID 核对 closed Agent 快照的能力、模式、controls、等待与注意力默认字段；勿启动 Provider。")
    return "".join(actions) or "逐项重放目录过滤、排序和游标错误，校验有序 ID、归属、pageInfo 和错误信封。"
