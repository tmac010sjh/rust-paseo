"""Isolated v0.21 Workspace labels: a nonempty catalog, journal and subscription."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping, Sequence

if __package__:
    from . import workspace_relations as workspace
else:
    import workspace_relations as workspace

SUITE = "labels"
VECTOR = "c603ad840d12d4e3af4e9982fccf41d148a7e39a4c031647f28ae438c79b5acd"
LIST = "workspace.label.list.request"
SET = "workspace.label.assignment.set.request"
UPDATE = "workspace.label.update.request"
DELETE = "workspace.label.delete.request"
INSPECT = "workspace.label.delete.inspect.request"
RELEASE = "subscription.release.request"
MUTATIONS = (SET, UPDATE, DELETE)
METHODS = (LIST, INSPECT, RELEASE, *MUTATIONS)
EVENT = "workspace.label.update"
MAX_EVENTS = 4
GENERATION = "<generation:1>"
SUBSCRIPTION = "rp5l-labels"
SNAPSHOTS = ("seed", "after-conflict", "colored", "after-rename", "after-delete", "end")
# Sync request ID -> full snapshot at the same catalog head.
RECONSTRUCT = {"current": "seed", "subscribe": "seed", "assignments-only": "seed",
               "created": "after-conflict", "renamed": "after-rename", "rename-only": "after-rename",
               "from-create": "after-delete", "from-seed": "after-delete", "end-changes": "end"}
PUBLIC_CODES = ("label_name_empty", "workspace_not_found", "label_name_taken", "label_not_found")
INITIAL = {
    "catalog": [{"name": "Needs Review", "color": "sky"}, {"name": "Stable", "color": "emerald"}],
    "assignments": {"A1": ["Stable", "Needs Review"], "BG": ["Needs Review"], "AR": ["Needs Review"]},
}


def reviewed(requests: Sequence[Mapping[str, Any]]) -> bool:
    try:
        return workspace._digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def evidence() -> dict:
    return {"registry": workspace.evidence(), "initial": INITIAL}


def prepare(root: Path, home: Path, kind: str) -> None:
    # workspace.prepare creates the private home exclusively, before daemon boot.
    workspace.prepare(root, home, kind)
    path = home / "projects" / "workspaces.json"
    rows = json.loads(path.read_text(encoding="utf-8"))
    for row in rows:
        if row["workspaceId"] in INITIAL["assignments"]:
            row["labels"] = INITIAL["assignments"][row["workspaceId"]]
    path.write_text(json.dumps(rows), encoding="utf-8")
    with path.with_name("workspace-labels.json").open("x", encoding="utf-8") as stream:
        json.dump(INITIAL["catalog"], stream)
    if _read_disk(home) != INITIAL:
        raise ValueError("label seed readback failed")


def _name(value: Any) -> bool:
    return isinstance(value, str) and " ".join(value.lower().split()) in (
        "needs review", "stable", "ship it", "in progress", "missing", "")


def _definition(value: Any) -> bool:
    return (isinstance(value, dict) and set(value) == {"name", "color"} and _name(value["name"])
            and value["color"] in ("sky", "emerald", "red", "violet", "orange", "pink"))


def _array(value: Any, check) -> bool:
    return isinstance(value, list) and all(check(entry) for entry in value)


def _valid_disk(value: Any) -> bool:
    return (isinstance(value, dict) and set(value) == {"catalog", "assignments"}
            and _array(value["catalog"], _definition) and isinstance(value["assignments"], dict)
            and all(key in workspace.WORKSPACE_IDS and _array(names, _name)
                    for key, names in value["assignments"].items()))


def _read_disk(home: Path) -> dict:
    def read(name: str) -> list:
        path = home / "projects" / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
            raise ValueError("invalid label fixture file")
        rows = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(rows, list):
            raise ValueError("invalid label fixture data")
        return rows

    rows = read("workspaces.json")
    if (len(rows) != len(workspace.WORKSPACE_IDS)
            or not all(isinstance(row, dict) and isinstance(row.get("workspaceId"), str) for row in rows)
            or {row["workspaceId"] for row in rows} != set(workspace.WORKSPACE_IDS)):
        raise ValueError("invalid label Workspace registry")
    # Never persist raw registry rows, cwd or nondeterministic mutation times.
    result = {"catalog": read("workspace-labels.json"),
              "assignments": {row["workspaceId"]: row["labels"] for row in rows if "labels" in row}}
    if not _valid_disk(result):
        raise ValueError("unreviewed label disk state")
    return result


def _checkpoint(method: str, key: str) -> bool:
    return method in MUTATIONS or key in SNAPSHOTS


def _sequence(value: Any, minimum: int = 0) -> bool:
    return type(value) is int and value >= minimum


def event_payload(frame: Any) -> dict | None:
    """Only uncorrelated label updates from this subscription may precede a reply."""
    if not isinstance(frame, dict) or set(frame) != {"type", "message"} or frame["type"] != "session":
        return None
    message = frame["message"]
    if not isinstance(message, dict) or set(message) != {"type", "payload"} or message["type"] != EVENT:
        return None
    data = message["payload"]
    if (not isinstance(data, dict) or data.get("subscriptionId", SUBSCRIPTION) != SUBSCRIPTION
            or not _sequence(data.get("seq"), 1) or not isinstance(data.get("generation"), str)
            or not data["generation"]):
        return None
    common = {"subscriptionId", "kind", "generation", "seq"}
    if (data.get("kind") == "upsert" and set(data) <= common | {"label", "previousName"}
            and _definition(data.get("label")) and _name(data.get("previousName", ""))):
        return data
    if data.get("kind") == "remove" and set(data) <= common | {"name"} and _name(data.get("name")):
        return data
    return None


def _generation_fields(record: dict):
    for event in record["events_before"]:
        data = event_payload(event)
        if data is None:
            raise ValueError("invalid label event")
        yield data
    envelope = record.get("message")
    message = envelope.get("message") if isinstance(envelope, dict) else None
    if not isinstance(message, dict) or not isinstance(message.get("payload"), dict):
        raise ValueError("invalid label envelope")
    if message.get("type") == "workspace.label.list.response":
        sync = message["payload"].get("sync")
        if not isinstance(sync, dict) or not isinstance(sync.get("generation"), str) or not sync["generation"]:
            raise ValueError("missing label generation")
        yield sync


class Recorder:
    def __init__(self, home: Path):
        self.home = home
        self.generations: list[str] = []
        self.disk: dict[str, dict] = {}

    def bind(self, request: Mapping[str, Any]) -> Mapping[str, Any]:
        message = request.get("message", {})
        cursor = message.get("sync", {})
        if cursor.get("generation") != GENERATION:
            return request
        if not self.generations:
            raise ValueError("cannot send an unobserved label generation")
        # Keep the vector immutable. In particular, never replace afterSeq by a local head.
        return {**request, "message": {**message, "sync": {**cursor, "generation": self.generations[0]}}}

    def observe(self, method: str | None, record: dict) -> dict:
        if method is None:
            return record
        for data in _generation_fields(record):
            value = data["generation"]
            if value == "rp5l-foreign":
                raise ValueError("foreign generation is not foreign")
            if value not in self.generations:
                self.generations.append(value)
            data["generation"] = f"<generation:{self.generations.index(value) + 1}>"
        key = record["message"]["message"]["payload"].get("requestId")
        if not isinstance(key, str):
            raise ValueError("missing label response ID")
        if _checkpoint(method, key):
            self.disk[key] = _read_disk(self.home)
        return record


def _valid_reply(method: str, data: dict) -> bool:
    if method == LIST:
        sync = data.get("sync")
        return (isinstance(sync, dict) and sync.get("mode") in ("snapshot", "changes")
                and _sequence(sync.get("headSeq")) and _array(data.get("labels"), _definition)
                and _array(sync.get("removals"), lambda row: isinstance(row, dict) and set(row) == {"name", "seq"}
                           and _name(row["name"]) and _sequence(row["seq"], 1)))
    if method == SET:
        return _definition(data.get("label")) and _array(data.get("workspaceLabels"), _name)
    if method == RELEASE:
        return data.get("subscriptionId") == SUBSCRIPTION
    return _sequence(data.get("affectedWorkspaceCount")) and (method != UPDATE or _definition(data.get("label")))


def _pairs(trace: Mapping[str, Any]):
    records = trace["records"]
    for index in range(2, len(records), 2):
        yield records[index]["message"]["message"], records[index + 1]


def _origin(request: dict) -> str | None:
    if "sync" not in request or request["requestId"] in ("stale", "future"):
        return None
    return {0: "seed", 1: "after-conflict", 2: "colored"}[request["sync"]["afterSeq"]]


def validate(trace: Mapping[str, Any], side: str) -> None:
    """Run after the common envelope, ID and exact-vector checks, also on offline replay."""
    disk = trace.get("label_disk")
    checkpoints = set()
    generations = set()
    cursors = {}
    for request, record in _pairs(trace):
        key, method = request["requestId"], request["type"]
        if _checkpoint(method, key):
            checkpoints.add(key)
        events = record.get("events_before")
        if not isinstance(events, list) or len(events) > MAX_EVENTS:
            raise ValueError("missing or excessive label updates")
        for data in _generation_fields(record):
            generation = data["generation"]
            if generation not in generations and generation != f"<generation:{len(generations) + 1}>":
                raise ValueError("unbound label generation")
            generations.add(generation)
        message = record["message"]["message"]
        payload = message["payload"]
        if message["type"] != "rpc_error":
            if not _valid_reply(method, payload):
                raise ValueError("malformed label reply")
            if method == LIST:
                sync = payload["sync"]
                cursors[key] = {"generation": sync["generation"], "afterSeq": sync["headSeq"]}
        if key == "seed" and (events or cursors.get(key) != {"generation": GENERATION, "afterSeq": 0}):
            raise ValueError("missing initial label cursor")
        source = _origin(request)
        if source and side == "node" and cursors.get(source) != request["sync"]:
            raise ValueError("wrong Node label cursor source")
    if not isinstance(disk, dict) or set(disk) != checkpoints or not all(map(_valid_disk, disk.values())):
        raise ValueError("invalid label checkpoints")


def observation(record: dict) -> dict:
    message = record["message"]["message"]
    result = {"events_before": [event_payload(event) for event in record["events_before"]]}
    if message["type"] != "rpc_error":
        payload = message["payload"]
        fields = {
            "workspace.label.list.response": ("labels",),
            "workspace.label.assignment.set.response": ("label", "workspaceLabels"),
            "workspace.label.update.response": ("label", "affectedWorkspaceCount"),
            "subscription.release.response": ("subscriptionId",),
        }.get(message["type"], ("affectedWorkspaceCount",))
        selected = {k: payload[k] for k in fields}
        if "labels" in selected:
            selected["sync"] = {k: payload["sync"][k] for k in ("mode", "generation", "headSeq", "removals")}
            if "subscriptionId" in payload:
                value = payload["subscriptionId"]
                selected["subscriptionId"] = value if value in (None, SUBSCRIPTION) else "<redacted>"
        result["label_result"] = selected
    return result


def _key(name: str) -> str:
    return " ".join(name.lower().split())


def _reconstruct(request: dict, pages: dict) -> dict:
    """Compare a name-keyed merge with an independent full read, not with the other peer."""
    start, change = _origin(request), request["requestId"]
    end = RECONSTRUCT[change]
    result = {"base": start, "target": end, "status": "blocked"}
    if not all(key in pages for key in (start, change, end)):
        return {**result, "reason": "no_typed_page"}
    base, delta, target = (pages[key] for key in (start, change, end))
    if base["sync"]["mode"] != "snapshot" or target["sync"]["mode"] != "snapshot":
        return {**result, "reason": "not_full_read"}
    cursor = request["sync"]
    if (base["sync"]["generation"] != cursor["generation"] or base["sync"]["headSeq"] != cursor["afterSeq"]):
        return {**result, "reason": "cursor_not_issued"}
    if delta["sync"]["mode"] != "changes":
        return {**result, "reason": "snapshot_fallback"}
    head = target["sync"]["headSeq"]
    if (any(p["sync"]["generation"] != cursor["generation"] for p in (delta, target))
            or delta["sync"]["headSeq"] != head or head < cursor["afterSeq"]
            or any(not cursor["afterSeq"] < r["seq"] <= head for r in delta["sync"]["removals"])):
        return {**result, "reason": "inconsistent_window"}
    indexed = []
    for page in (base, delta, target):
        by_name = {_key(row["name"]): row for row in page["labels"]}
        if len(by_name) != len(page["labels"]):
            return {**result, "reason": "duplicate_key"}
        indexed.append(by_name)
    merged, upserts, expected = indexed
    for row in delta["sync"]["removals"]:
        merged.pop(_key(row["name"]), None)
    merged.update(upserts)
    return {**result, "status": "equal" if merged == expected else "different",
            "extra": sorted(merged[k]["name"] for k in merged.keys() - expected.keys()),
            "missing": sorted(expected[k]["name"] for k in expected.keys() - merged.keys()),
            "changed": sorted(expected[k]["name"] for k in expected.keys() & merged.keys() if merged[k] != expected[k])}


def summary(trace: Mapping[str, Any]) -> dict:
    disk = trace["label_disk"]
    previous = INITIAL
    transitions, pages, events = {}, {}, {}
    for request, record in _pairs(trace):
        key = request["requestId"]
        message = record["message"]["message"]
        if message["type"] == "workspace.label.list.response":
            pages[key] = message["payload"]
        if record["events_before"]:
            events[key] = [event_payload(event)["seq"] for event in record["events_before"]]
        if key in disk:
            current = disk[key]
            if current != previous:
                transitions[key] = {
                    "catalog_changed": current["catalog"] != previous["catalog"],
                    "assignments_changed": [w for w in workspace.WORKSPACE_IDS
                                            if current["assignments"].get(w) != previous["assignments"].get(w)],
                }
            previous = current
    return {
        "event_seqs_before": events, "disk_checkpoints": len(disk), "disk_transitions": transitions,
        "snapshot_matches_disk": {
            key: pages[key]["labels"] == disk[key]["catalog"]
            if key in pages and pages[key]["sync"]["mode"] == "snapshot" else None for key in SNAPSHOTS
        },
        "catch_up": {req["requestId"]: _reconstruct(req, pages)
                     for req, _ in _pairs(trace) if req["requestId"] in RECONSTRUCT},
    }


def repair_action(item: dict) -> str:
    key = item["request_id"]
    if key == "subscribe":
        return "复核旧客户端订阅的 subscriptionId 缺省及初始同步；核对 create 至 delete 的推送顺序和释放后的交付边界。"
    if key in ("renamed", "from-create", "from-seed", "end-changes"):
        return "对照 rename-only 与同代全量快照复核追赶合并；上游跨改色再改名时缺少旧名移除项，先确认客户端约定，不盲目复制。"
    return {
        LIST: "复核 labels_snapshot 对现存目录的读取；区分无游标、同代追赶、外代和超前游标，勿以空快照冒充增量。",
        INSPECT: "授权后按归一化名称统计受影响工作区，包含后台与归档；区分未知名称的 0 与空白名错误。",
        SET: "复核分配授权与归档限制、规范名称和既有颜色；检查分配落盘，只有新建定义才应推进目录序号。",
        UPDATE: "按名称键校验冲突和空名；改名与改色一起提交，区分仅改色和重写分配，核对 previousName 与实际影响数。",
        DELETE: "检查删除前的分配与落盘清理；复核重复删除返回 0、增量移除序号和释放订阅后的交付。",
        RELEASE: "核对标签订阅释放与重复释放 ACK；另复测释放后的更新，不能仅据 ACK 判定已停止交付。",
    }[item["method"]]
