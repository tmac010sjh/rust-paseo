"""Read-only Workspace registry fixture and field-scoped relations over real RPCs."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence


SUITE = "workspace"
PARENTS = "project.list.request"
LIST = "fetch_workspaces_request"
DETAIL = "fetch_workspace_request"
ARCHIVE = "workspace.archive.list.request"
ROOT = "<registry>"
SERVER = "srv_rp5l00000030"  # Public synthetic ID, not a credential.
PROJECTS = ("A", "B", "C")
# id, project, display name, seconds. Both page heads end at B1, not at the
# same sort value. AR is newer than every visible row but is not active.
WORKSPACES = (
    ("A1", "A", "Alpine", 10), ("A2", "A", "Zephyr", 30), ("B1", "B", "Birch", 20),
    ("BG", "B", "Nimbus", 40), ("AR", "A", "Retired", 50),
)


def _digest(value: Any) -> str:
    canonical = json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
    return hashlib.sha256(canonical.encode()).hexdigest()


def _seed(base: str = ROOT) -> dict[str, Any]:
    def timestamp(second: int) -> str:
        return f"2026-01-01T00:00:{second:02d}.000Z"

    common = {"createdAt": timestamp(0), "archivedAt": None}
    projects = [{**common, "projectId": key, "projectKey": f"host:{SERVER}:{base}/{key}", "kind": "non_git",
                 "rootPath": f"{base}/{key}", "displayName": f"Project {key}", "updatedAt": timestamp(0)}
                for key in PROJECTS]
    workspaces = [{**common, "workspaceId": key, "projectId": parent, "kind": "directory",
                   "displayName": name, "title": name, "cwd": f"{base}/{parent}/{key}",
                   "updatedAt": timestamp(second), "background": key == "BG",
                   "archivedAt": timestamp(second) if key == "AR" else None}
                  for key, parent, name, second in WORKSPACES]
    return {"projects": projects, "workspaces": workspaces}


def evidence() -> dict[str, Any]:
    return {"sha256": _digest(_seed()), "server_id": SERVER, "project_ids": list(PROJECTS), "agent_count": 0,
            "workspace_projects": {key: parent for key, parent, _, _ in WORKSPACES},
            "background": ["BG"], "archived": ["AR"]}


def prepare(root: Path, home: Path, kind: str) -> None:
    if home != {"Node": root / "node-home" / ".paseo", "Rust": root / "rust-home"}.get(kind):
        raise ValueError("invalid Workspace seed home")
    if kind == "Node":
        home.parent.mkdir(mode=0o700)
    home.mkdir(mode=0o700)
    (home / "projects").mkdir(mode=0o700)
    # Pre-converge the host keys; otherwise boot-time metadata reconciliation
    # can race the first registry read and change them between P and F.
    with (home / "server-id").open("x", encoding="utf-8") as stream:
        (home / "server-id").chmod(0o600)
        stream.write(SERVER + "\n")
    base = root / "registry"
    base.mkdir(mode=0o700)
    seed = _seed(str(base))
    for key in PROJECTS:
        (base / key).mkdir(mode=0o700)
    for key, parent, _, _ in WORKSPACES:
        (base / parent / key).mkdir(mode=0o700)
    for name, rows in seed.items():
        with (home / "projects" / f"{name}.json").open("x", encoding="utf-8") as stream:
            json.dump(rows, stream)


# Canonical JSON digest pins *all* inputs, including both opaque Node cursors.
VECTOR = "a637233457545ce350cf15fff80673fed5ef38507188ea32b5641391f2dd309f"
METHODS = {"P": PARENTS, **dict.fromkeys("D DH DT F H T G GF A C Q I S J X".split(), LIST),
           **dict.fromkeys(("L", "LA", "LX"), DETAIL), **dict.fromkeys(("R", "RI", "RX"), ARCHIVE)}
# Request ancestry is not a dependency graph of the observations.
DERIVE_FROM = {"DH": "D", "DT": "DH", "F": "D", "H": "F", "T": "H", "G": "F", "GF": "F",
               "A": "F", "C": "F", "Q": "D", "I": "DH", "S": "T", "J": "DT", "X": "DH",
               "LA": "L", "LX": "L", "RI": "R", "RX": "R"}
CURSOR_FROM = {"DT": "DH", "T": "H", "S": "H", "J": "DH", "X": "dir-first"}
WORKSPACE_IDS = tuple(row[0] for row in WORKSPACES)


def reviewed(requests: Sequence[Mapping[str, Any]]) -> bool:
    try:
        return _digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def is_seeded_reply(message: Mapping[str, Any]) -> bool:
    key = message["payload"].get("requestId")
    return (isinstance(key, str) and key in METHODS
            and message.get("type") == METHODS[key].removesuffix("request") + "response")


def reserved(request: Mapping[str, Any]) -> bool:
    method = request.get("type")
    return (method in (LIST, ARCHIVE) or (method == DETAIL and request.get("workspaceId") in (*WORKSPACE_IDS, "absent"))
            or (method == PARENTS and request.get("requestId") == "P"))


class Recorder:
    """Alias only exact fixture paths. Never rewrite request fields or cursor bytes."""

    def __init__(self, root: Path):
        self.root = str(root)
        seed = _seed()
        paths = [p[key] for p in seed["projects"] for key in ("rootPath", "projectKey")]
        paths.extend(w["cwd"] for w in seed["workspaces"])
        self.aliases = {path.replace(ROOT, str(root / "registry")): path for path in paths}

    def observe(self, method: str | None, record: dict[str, Any]) -> dict[str, Any]:
        def visit(value: Any, field: str = "") -> Any:
            if isinstance(value, dict):
                return {k: visit(v, k) for k, v in value.items()}
            if isinstance(value, list):
                return [visit(v) for v in value]
            if isinstance(value, str) and field in ("cwd", "projectRootPath", "workspaceDirectory", "projectKey"):
                return self.aliases.get(value, value)
            return value

        normalized = visit(record)
        if self.root in json.dumps(normalized, ensure_ascii=False):
            raise ValueError("unrecognized temporary path in Workspace capture")
        return normalized


@dataclass(frozen=True)
class Slot:
    # Raw payload retained locally for exact pageInfo/descriptor comparison;
    # only the projection goes into the report. None means no usable response.
    payload: Mapping[str, Any]
    projection: dict[str, Any] | None

    def __getitem__(self, field: str) -> Any:
        if self.projection is None:
            raise ValueError("blocked Workspace slot cannot be read")
        return self.projection[field]


def _ids(rows: Any, key: str, allowed: Sequence[str]) -> list[str]:
    if (not isinstance(rows, list) or any(not isinstance(row, dict) or row.get(key) not in allowed for row in rows)):
        raise ValueError("invalid Workspace identifiers")
    return [row[key] for row in rows]


def _project(method: str, payload: Mapping[str, Any], request: Mapping[str, Any]) -> dict[str, Any] | None:
    if method == PARENTS:
        return {"ordered_ids": _ids(payload.get("projects"), "projectId", PROJECTS)}
    if method == ARCHIVE:
        rows = payload.get("workspaces")
        if type(payload.get("hasMore")) is not bool:
            raise ValueError("invalid archive page")
        return {"ordered_ids": _ids(rows, "workspaceId", WORKSPACE_IDS),
                "project_ids": _ids(rows, "projectId", PROJECTS), "has_more": payload["hasMore"]}
    if method == DETAIL:
        if "workspace" not in payload or "error" not in payload:
            raise ValueError("missing Workspace lookup result")
        row = payload["workspace"]
        if payload["error"] is not None:
            if not isinstance(payload["error"], str) or row is not None:
                raise ValueError("ambiguous Workspace lookup failure")
            return None
        if row is None:
            return {"workspace_id": None}
        return {"workspace_id": _ids([row], "id", WORKSPACE_IDS)[0],
                "project_id": _ids([row], "projectId", PROJECTS)[0]}
    page = payload.get("pageInfo")
    if (not isinstance(page, dict) or type(page.get("hasMore")) is not bool
            or type(page.get("totalCount")) is not int or page["totalCount"] < 0):
        raise ValueError("invalid Workspace pageInfo")
    for field in ("prevCursor", "nextCursor"):
        value = page.get(field, ...)
        if value is not None and not (isinstance(value, str) and 0 < len(value) <= 1024):
            raise ValueError("invalid Workspace cursor")
    if page["hasMore"] != (page["nextCursor"] is not None):
        raise ValueError("inconsistent Workspace continuation")
    rows = payload.get("entries")
    ids = _ids(rows, "id", WORKSPACE_IDS)
    if any(type(row.get("background", False)) is not bool for row in rows):
        raise ValueError("invalid Workspace background flag")
    return {"ordered_ids": ids, "project_ids": _ids(rows, "projectId", PROJECTS),
            "empty_project_ids": _ids(payload.get("emptyProjects"), "projectId", PROJECTS),
            "background_ids": [row["id"] for row in rows if row.get("background")],
            "total_count": page["totalCount"], "has_more": page["hasMore"],
            "has_prev_cursor": page["prevCursor"] is not None,
            "prev_matches_input": page["prevCursor"] == request.get("page", {}).get("cursor")}


def agent_cursor(records: Sequence[Mapping[str, Any]], side: str) -> str | None:
    """The foreign cursor must come from a *successful* Agent page, not an error or a lookalike."""
    for record in records[3::2]:
        message = record["message"]["message"]
        payload = message["payload"]
        if payload["requestId"] != CURSOR_FROM["X"]:
            continue
        if (message["type"] == "fetch_agents_response" and payload.get("error") is None
                and payload.get("entries") and payload["pageInfo"]["hasMore"]):
            return payload["pageInfo"]["nextCursor"]
    if side == "node":
        raise ValueError("missing successful Agent cursor source")
    return None


def project(records: Sequence[Mapping[str, Any]], side: str, agent: str | None) -> dict[str, Slot]:
    """Called after common envelope validation. Index by actual reply ID, never zip named slots to offsets."""
    slots: dict[str, Slot] = {}
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        request, reply = (r["message"]["message"] for r in (sent, received))
        payload = reply["payload"]
        key = payload["requestId"]
        if (not isinstance(key, str) or key != request["requestId"] or key in slots
                or METHODS.get(key) != request["type"]):
            raise ValueError("unexpected or duplicate Workspace slot")
        if side == "node" and key in CURSOR_FROM:
            origin = CURSOR_FROM[key]
            source = slots.get(origin)
            cursor = agent if key == "X" else None
            if source and source.projection and source.projection["ordered_ids"]:
                cursor = source.payload["pageInfo"]["nextCursor"]
            if not cursor or cursor != request["page"]["cursor"]:
                raise ValueError("unverified Workspace cursor source")
        if reply["type"] == "rpc_error":
            if (not isinstance(payload.get("code"), str) or not payload["code"] or not payload.get("error")
                    or payload.get("requestType") != request["type"]
                    or {"entries", "pageInfo", "emptyProjects", "workspace", "workspaces", "projects", "hasMore"} & payload.keys()):
                raise ValueError("invalid Workspace error")
            projection = None
        else:
            if request["type"] != DETAIL and payload.get("error") is not None:
                raise ValueError("ambiguous Workspace response")
            projection = _project(request["type"], payload, request)
        slots[key] = Slot(payload, projection)
    if slots.keys() != METHODS.keys():
        raise ValueError("incomplete Workspace evidence")
    return slots


def add_evidence(item: dict[str, Any], request: Mapping[str, Any], node: Mapping[str, Slot],
                 rust: Mapping[str, Slot], agent: str | None) -> None:
    key = item["request_id"]
    facts: dict[str, Any] = {}
    for side, slot in (("upstream", node[key]), ("rust", rust[key])):
        if slot.projection is not None:
            item[side]["workspace"] = slot.projection
    if key in DERIVE_FROM:
        facts["derive_from"] = DERIVE_FROM[key]
    if origin := CURSOR_FROM.get(key):
        issued = agent if key == "X" else rust[origin].payload.get("pageInfo", {}).get("nextCursor")
        facts["cursor_from"] = {"suite": "directory" if key == "X" else SUITE, "node_request_id": origin,
                                "also_issued_by_rust": issued == request["page"]["cursor"] if issued else None}
    if request["type"] == LIST and node[key].projection is not None and rust[key].projection is not None:
        a, b = node[key], rust[key]
        facts["ordered_ids_match"] = a["ordered_ids"] == b["ordered_ids"]
        facts["page_info_match"] = a.payload["pageInfo"] == b.payload["pageInfo"]
        facts["empty_projects_match"] = a["empty_project_ids"] == b["empty_project_ids"]
    if facts:
        item["workspace"] = facts


# A relation declares *only* the fields it reads. Selectors are JSON Pointer
# segments relative to payload; * denotes one array index, not a string glob.
IDS = ("entries/*/id",)
OWNERS = ("entries/*/projectId",)
EMPTY = ("emptyProjects/*/projectId",)
ARCHIVED = ("workspaces/*/workspaceId",)
LOOKUP = ("workspace/id",)
PREFIX = "/message/message/payload/"


def _intersects(path: str, selectors: Sequence[str]) -> bool:
    if not path.startswith(PREFIX):
        return False
    parts = path[len(PREFIX):].split("/")
    # Adding/removing an entire row also changes that row's id.
    return any(all(a == b or (b == "*" and a.isdecimal()) for a, b in zip(parts, selector.split("/")))
               for selector in selectors)


def _delta(expected: list[str], actual: list[str], *, ordered: bool = True) -> dict[str, Any]:
    # Set subtraction loses exactly the repeated continuation row we need to diagnose.
    left, right = Counter(expected), Counter(actual)
    return {"ok": expected == actual if ordered else left == right,
            "missing": list((left - right).elements()), "extra": list((right - left).elements()),
            **({"order_match": expected == actual} if ordered else {})}


def _disjoint(left: list[str], right: list[str]) -> dict[str, Any]:
    overlap = list((Counter(left) & Counter(right)).elements())
    return {"ok": not overlap, "overlap": overlap}


def _background(full: Slot, visible: Slot) -> dict[str, Any]:
    before, after = full["ordered_ids"], visible["ordered_ids"]
    delta = _delta(before, after, ordered=False)
    return {"ok": (not delta["missing"] and delta["extra"] == visible["background_ids"] == ["BG"]
                   and not full["background_ids"]), "added": delta["extra"], "removed": delta["missing"],
            "flagged": visible["background_ids"]}


def _scoped(full: Slot, scoped: Slot, parent: str) -> dict[str, Any]:
    expected = [key for key, owner in zip(full["ordered_ids"], full["project_ids"], strict=True) if owner == parent]
    result = _delta(expected, scoped["ordered_ids"])
    empty = [key for key in full["empty_project_ids"] if key == parent]
    result["empty_match"] = empty == scoped["empty_project_ids"]
    result["owners_match"] = all(owner == parent for owner in scoped["project_ids"])
    result["ok"] &= result["empty_match"] and result["owners_match"]
    return result


def _partition(parents: Slot, full: Slot) -> dict[str, Any]:
    owners = list(dict.fromkeys(full["project_ids"]))
    empty = full["empty_project_ids"]
    result = _delta(parents["ordered_ids"], owners + empty, ordered=False)
    result["overlap"] = _disjoint(owners, empty)["overlap"]
    result["ok"] &= not result["overlap"]
    return result


def compile_relations(node: Mapping[str, Slot], rust: Mapping[str, Slot], items: Sequence[dict],
                      repairs: Sequence[dict], changes: Callable) -> dict[str, Any]:
    """Join witnesses to existing sample repairs by (reply ID, field), never by first failure."""
    samples = {i["request_id"]: i for i in items if i["suite"] == SUITE}
    tickets = {r["item_id"]: r for r in repairs}
    relations = {}

    def check(name: str, reads: dict[str, tuple[str, ...]], evaluate: Callable) -> None:
        relation = {"inputs": list(reads), "repair_ids": []}
        for side, slots in (("upstream", node), ("rust", rust)):
            blocked = [key for key in reads if slots[key].projection is None]
            if blocked:
                relation[side] = {"ok": None, "blocked_by": blocked}
            else:
                relation[side] = evaluate(*(slots[key] for key in reads))
        relations[name] = relation
        if relation["upstream"] == relation["rust"]:
            return
        unavailable = set(relation["upstream"].get("blocked_by", []) + relation["rust"].get("blocked_by", []))
        for key, fields in reads.items():
            sample = samples[key]
            ticket = tickets.get(sample["id"])
            if not ticket or sample["status"] == "match" or (unavailable and key not in unavailable):
                continue
            if unavailable:
                fields = ("code", "error", "requestType")
            paths = [d["path"] for d in sample["changes"] if _intersects(d["path"], fields)]
            if paths:
                ticket.setdefault("workspace_relations", {})[name] = paths
                relation["repair_ids"].append(ticket["id"])

    for chain, full, head, tail in (("default", "D", "DH", "DT"), ("name", "F", "H", "T")):
        check(chain + ".stitch", {full: IDS, head: IDS, tail: IDS},
              lambda f, h, t: _delta(f["ordered_ids"], h["ordered_ids"] + t["ordered_ids"]))
        check(chain + ".overlap", {head: IDS, tail: IDS},
              lambda h, t: _disjoint(h["ordered_ids"], t["ordered_ids"]))
        check(chain + ".empty_first", {full: EMPTY, head: EMPTY},
              lambda f, h: _delta(f["empty_project_ids"], h["empty_project_ids"]))
        check(chain + ".empty_tail", {tail: EMPTY}, lambda t: _delta([], t["empty_project_ids"]))
        count = ("pageInfo/totalCount",)
        check(chain + ".counts", {full: IDS + count, head: count, tail: count},
              lambda f, h, t: {"ok": len(f["ordered_ids"]) == f["total_count"] == h["total_count"] == t["total_count"]})
        check(chain + ".continuation", {head: ("pageInfo/hasMore",), tail: ("pageInfo/prevCursor", "pageInfo/hasMore")},
              lambda h, t: {"ok": h["has_more"] and t["prev_matches_input"] and not t["has_more"]})
    check("sort.membership", {"D": IDS, "F": IDS},
          lambda d, f: _delta(d["ordered_ids"], f["ordered_ids"], ordered=False))
    check("parents.partition", {"P": ("projects/*/projectId",), "F": OWNERS + EMPTY}, _partition)
    for parent in ("A", "C"):
        fields = IDS + OWNERS + EMPTY
        check("project." + parent, {"F": fields, parent: fields}, lambda f, p: _scoped(f, p, parent))
    flags = IDS + ("entries/*/background",)
    check("background.added", {"F": flags, "G": flags}, _background)
    check("background.forms", {"G": IDS, "GF": IDS}, lambda g, gf: _delta(g["ordered_ids"], gf["ordered_ids"]))
    check("archive.disjoint", {"G": IDS, "R": ARCHIVED}, lambda g, r: _disjoint(g["ordered_ids"], r["ordered_ids"]))
    for suffix, target in (("I", "AR"), ("X", "absent")):
        check("archive.filter." + suffix, {"R": ARCHIVED, "R" + suffix: ARCHIVED},
              lambda r, subset: _delta([i for i in r["ordered_ids"] if i == target], subset["ordered_ids"]))
    for label, lookup, archive, expected in (("archived", "LA", "RI", ["AR"]), ("absent", "LX", "RX", [])):
        check("lookup." + label, {lookup: LOOKUP, archive: ARCHIVED},
              lambda detail, page: {"ok": detail["workspace_id"] is None and page["ordered_ids"] == expected,
                                    "null": detail["workspace_id"] is None, "archive_ids": page["ordered_ids"]})

    # A descriptor mismatch has a dynamic field mask. Keep ID equality and
    # descriptor equality separate: unrelated schema gaps must not implicate L.
    check("lookup.active", {"F": IDS, "L": LOOKUP},
          lambda f, l: {"ok": l["workspace_id"] == "A1" and f["ordered_ids"].count("A1") == 1})
    reads = {"F": IDS, "L": LOOKUP}

    def descriptor(full: Slot, detail: Slot) -> dict[str, Any]:
        if detail["workspace_id"] != "A1" or full["ordered_ids"].count("A1") != 1:
            return {"ok": None, "unpaired": True}
        index = full["ordered_ids"].index("A1")
        fields = [d["path"] for d in changes(full.payload["entries"][index], detail.payload["workspace"])]
        reads["F"] += tuple(f"entries/{index}{path}" for path in fields)
        reads["L"] += tuple(f"workspace{path}" for path in fields)
        return {"ok": not fields, "fields": fields}

    check("lookup.descriptor", reads, descriptor)
    return relations


def repair_action(item: Mapping[str, Any]) -> str:
    method = item["method"]
    if method == PARENTS:
        return "保留原始项目顺序；按 projectId 对齐核对 projectIconRevision，区分分片遍历顺序与父项丢失。"
    if method == ARCHIVE:
        return "核对归档过滤与 workspaceId 精确查找；不要把普通单查的 null 当成未归档。"
    if any(i["response_type"] == "rpc_error" for i in (item["upstream"], item["rust"])):
        if item["request_id"] in ("I", "S", "J", "X", "DT", "T"):
            return "重放原始分页串，核对排序、查询状态、跨目录游标和 invalid_cursor 错误信封。"
        return "核对已授权工作区查询的分发和错误信封；请求失败不是空结果，先恢复受阻的观察项。"
    actions = []
    if any(d["path"] == PREFIX + "subscriptionId" for d in item["changes"]):
        actions.append("未订阅时省略 subscriptionId，勿补 null。")
    if any(d["path"].startswith((PREFIX + "workspace/", PREFIX + "entries/")) for d in item["changes"]):
        actions.append("按工作区 ID 对齐核对列表与单查描述符的项目归属、可空字段、metadata 与 updatedAt。")
    return "".join(actions) or "对照工作区可见性、空项目、归档与完整 pageInfo；沿关联判据重放输入。"
