"""Projected Timeline reads over one synthetic, closed, provider-free history."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Sequence


AGENT = "00000000-0000-4000-8000-000000005027"
EPOCH = "<epoch:1>"
STALE = "rp5l-expired"
VECTOR = "7d1cff9808088e25f914a2526dc1cac4d8092c54fb142356c1b2da6d64522a0d"
# A cursor used for navigation must actually have been returned by this peer.
CURSORS = {
    "history-before": ("history-tail", "startCursor"),
    "history-after": ("history-before", "endCursor"),
    "history-before-first": ("history-before", "startCursor"),
    "history-after-last": ("history-after", "endCursor"),
}


def _digest(value: Any) -> str:
    canonical = json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
    return hashlib.sha256(canonical.encode()).hexdigest()


def reviewed(requests: Sequence[Mapping[str, Any]]) -> bool:
    try:
        return _digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def _seed() -> dict[str, Any]:
    # The tool rows are inert display data. Nothing invokes a tool or provider.
    tool = {"type": "tool_call", "callId": "t1", "name": "sample", "error": None,
            "detail": {"type": "unknown", "input": {}, "output": None}}
    items = [
        {"type": "user_message", "messageId": "u1", "text": "first"},
        {"type": "assistant_message", "messageId": "a1", "text": "part "},
        {"type": "assistant_message", "messageId": "a1", "text": "two"},
        {**tool, "status": "running"},
        {"type": "assistant_message", "messageId": "a2", "text": "between"},
        {**tool, "status": "completed", "detail": {**tool["detail"], "output": "ok"}},
        {"type": "user_message", "messageId": "u2", "text": "second"},
        {"type": "assistant_message", "messageId": "a3", "text": "done"},
    ]
    entries = [{"provider": "claude", "timestamp": f"2026-01-01T00:00:{seq:02d}.000Z",
                "turnId": "turn-a" if seq <= 6 else "turn-b", "item": item}
               for seq, item in enumerate(items, 1)]
    agent = {"id": AGENT, "cwd": "<project>", "provider": "claude", "lastStatus": "closed",
             "createdAt": entries[0]["timestamp"], "updatedAt": entries[-1]["timestamp"],
             "resumeOnStartup": False, "labels": {}, "metadata": {}}
    return {"agent": agent, "entries": entries}


def evidence() -> dict[str, Any]:
    seed = _seed()
    return {"agent_id": AGENT, "status": "closed", "source_rows": len(seed["entries"]), "sha256": _digest(seed)}


def prepare(root: Path, home: Path, kind: str) -> None:
    """Write exclusively under the fresh temporary root, before starting the daemon."""
    seed = _seed()
    seed["agent"]["cwd"] = str(root / "project")
    if kind == "Node":
        with (root / "timeline-seed.json").open("x", encoding="utf-8") as stream:
            json.dump(seed, stream)
        return
    if kind != "Rust" or home != root / "rust-home":
        raise ValueError("invalid Timeline home")
    home.mkdir(mode=0o700)
    for name in ("agents", "timelines"):
        (home / name).mkdir(mode=0o700)
    with (home / "agents" / f"{AGENT}.json").open("x", encoding="utf-8") as stream:
        json.dump(seed["agent"], stream)
    with (home / "timelines" / f"{AGENT}.jsonl").open("x", encoding="utf-8") as stream:
        for seq, row in enumerate(seed["entries"], 1):
            stream.write(json.dumps({"seq": seq, **row}) + "\n")


def _cursor_matches(request: Mapping[str, Any], pages: Mapping[str, Any]) -> bool:
    origin = CURSORS.get(request["requestId"])
    if not origin:
        return True
    name, field = origin
    observed = pages.get(name, {}).get(field)
    return isinstance(observed, Mapping) and _digest(observed) == _digest(request["cursor"])


class Recorder:
    """Bind only the reviewed epoch alias, never a literal from another peer."""

    def __init__(self) -> None:
        self.epoch: str | None = None
        self.pages: dict[str, Any] = {}

    def bind(self, request: Mapping[str, Any]) -> Mapping[str, Any]:
        message = request.get("message", {})
        cursor = message.get("cursor")
        # Search uses a numeric offset, not a Timeline cursor.
        if not isinstance(cursor, Mapping) or cursor.get("epoch") != EPOCH:
            return request
        if not self.epoch or not _cursor_matches(message, self.pages):
            raise ValueError("cursor does not follow this daemon's previous page")
        return {**request, "message": {**message, "cursor": {**cursor, "epoch": self.epoch}}}

    def observe(self, method: str | None, response: dict[str, Any]) -> dict[str, Any]:
        if method is None:
            return response
        session = response.get("message")
        message = session.get("message") if isinstance(session, dict) else None
        payload = message.get("payload") if isinstance(message, dict) else None
        if not isinstance(payload, dict):
            raise ValueError("missing Timeline payload")
        if self.epoch is None:
            epoch = payload.get("epoch")
            if (payload.get("requestId") != "history-tail" or not payload.get("entries")
                    or not isinstance(epoch, str) or not epoch or epoch in (EPOCH, STALE)):
                raise ValueError("missing seeded tail or epoch")
            self.epoch = epoch
        if message.get("type") == "rpc_error":
            return response
        for obj in (payload, payload.get("startCursor"), payload.get("endCursor")):
            if obj is not None:
                if not isinstance(obj, dict) or obj.get("epoch") != self.epoch:
                    raise ValueError("inconsistent epoch on unchanged history")
                obj["epoch"] = EPOCH
        if not isinstance(payload.get("requestId"), str):
            raise ValueError("missing Timeline correlation ID")
        self.pages[payload["requestId"]] = payload
        return response


def _seq(value: Any) -> bool:
    return type(value) is int and 1 <= value <= 8


def _valid_page(payload: Mapping[str, Any]) -> bool:
    agent = payload.get("agent")
    entries = payload.get("entries")
    if (not isinstance(agent, Mapping) or agent.get("id") != AGENT or agent.get("status") != "closed"
            or not isinstance(entries, list) or len(entries) > 8
            or payload.get("projection") not in ("projected", "canonical")
            or payload.get("direction") not in ("tail", "after", "before")
            or not isinstance(payload.get("window"), Mapping)
            or not all(isinstance(payload.get(k), bool) for k in ("hasOlder", "hasNewer", "reset", "gap", "staleCursor"))):
        return False
    for field in ("startCursor", "endCursor"):
        cursor = payload.get(field, ...)
        if cursor is not None and (not isinstance(cursor, Mapping) or cursor.get("epoch") != EPOCH
                                   or not _seq(cursor.get("seq"))):
            return False
    return all(isinstance(entry, Mapping) and isinstance(entry.get("item"), Mapping)
               and _seq(entry.get("seqStart")) for entry in entries)


def valid_history(records: Sequence[Mapping[str, Any]]) -> bool:
    """After envelope correlation, check provenance, not equality of projected content."""
    pages: dict[str, Any] = {}
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        request = sent["message"]["message"]
        message = received["message"]["message"]
        payload = message["payload"]
        if not _cursor_matches(request, pages):
            return False
        if message["type"] == "rpc_error":
            if request["type"] == "fetch_agent_timeline_request" or "epoch" in payload:
                return False
            continue
        if (payload.get("agentId") != AGENT or payload.get("epoch") != EPOCH
                or payload.get("error", ...) is not None):
            return False
        if request["type"] == "fetch_agent_timeline_request":
            if not _valid_page(payload):
                return False
            pages[request["requestId"]] = payload
        elif request["type"] == "agent.timeline.search.request":
            hits = payload.get("locations")
            if (not isinstance(hits, list) or "nextCursor" not in payload
                    or not all(isinstance(hit, Mapping) and _seq(hit.get("seq"))
                               and hit.get("role") in ("user", "assistant") for hit in hits)):
                return False
        else:
            prompts = payload.get("prompts")
            if not isinstance(prompts, list) or not all(isinstance(row, Mapping) and _seq(row.get("seq")) for row in prompts):
                return False
    return bool(pages["history-tail"]["entries"] and pages["history-all"]["entries"])


def observation(record: Mapping[str, Any]) -> dict[str, Any]:
    """Summarize the validated envelopes. Do not copy prompts, text or tool data."""
    message = record["message"]["message"]
    payload = message["payload"]
    if message["type"] == "rpc_error":
        return {}
    if message["type"] == "agent.timeline.search.response":
        locations = [{"seq": row["seq"], "role": row["role"],
                      **({"count": row["count"]} if type(row.get("count")) is int else {})}
                     for row in payload["locations"]]
        return {"locations": locations, "has_next_cursor": payload["nextCursor"] is not None}
    if message["type"] == "agent.timeline.list_prompts.response":
        return {"prompt_seqs": [row["seq"] for row in payload["prompts"]]}
    page = {k: payload[k] for k in ("projection", "direction", "hasOlder", "hasNewer", "gap", "reset", "staleCursor")}
    if isinstance(payload.get("mergeWindow"), bool):
        page["mergeWindow"] = payload["mergeWindow"]
    for key in ("startCursor", "endCursor"):
        page[key] = payload[key]["seq"] if payload[key] else None
    page["entry_spans"] = [[row["seqStart"], row.get("seqEnd") if _seq(row.get("seqEnd")) else None]
                           for row in payload["entries"]]
    return {"page": page}


def add_evidence(item: dict[str, Any], expected: Mapping[str, Any], actual: Mapping[str, Any]) -> None:
    item["upstream"].update(observation(expected))
    item["rust"].update(observation(actual))
    if item["method"] != "fetch_agent_timeline_request":
        return
    # Entire reply still counts as changed when only the Agent snapshot differs.
    prefix = "/message/message/payload/agent"
    paths = [change["path"] for change in item["changes"]]
    outside = [path for path in paths if path != prefix and not path.startswith(prefix + "/")]
    item["timeline"] = {
        "agent_match": len(outside) == len(paths), "page_match": not outside,
        "entries_match": not any(p.startswith("/message/message/payload/entries") for p in outside),
    }
    origin = CURSORS.get(item["request_id"])
    if origin:
        item["timeline"]["cursor_from"] = {"request_id": origin[0], "field": origin[1]}


def summary(items: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    pages = [item["timeline"] for item in items if "timeline" in item]
    return {"pages": len(pages), "matching_agents": sum(page["agent_match"] for page in pages),
            "matching_entries": sum(page["entries_match"] for page in pages),
            "matching_pages_excluding_agent": sum(page["page_match"] for page in pages)}


def repair_action(item: Mapping[str, Any]) -> str:
    if item["method"] == "agent.timeline.search.request":
        return ("接入已授权的只读历史搜索；对投影消息匹配，返回 seqEnd、role、count 与 nextCursor；"
                "重放合并分片、大小写与空白、cursor=5 及未命中，勿把不支持视作空结果。")
    if item["method"] == "agent.timeline.list_prompts.request":
        return ("接入已授权的历史提示词索引；仅选用户消息，核对 seq=1、7、timestamp、preview 和当前 epoch，"
                "不恢复 Provider。")
    actions = []
    if not item["timeline"]["agent_match"]:
        actions.append("核对 agent_snapshot 的 closed 分支：区分离线能力和运行时能力，复查 availableModes、controls、options、等待与注意力默认字段，勿启动 Provider。")
    if not item["timeline"]["page_match"]:
        if item["request_id"] == "history-canonical":
            actions.append("复核 v0.21 对显式 canonical 仍返回 projected 的行为；隔离 Rust 原始历史扩展与兼容模式，保留原有 canonical 磁盘分页测试。")
        else:
            actions.append("重放固定历史，逐项核对源覆盖、事件内容、方向、游标和 reset/staleCursor/gap 标志。")
    return "".join(actions)
