"""Reviewed project-config experiments. No external roots or scripts."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Any, Mapping, Sequence


ROOT = "<project>"
RESTART_BEFORE = "project-list-restarted"
CONFIG_METHODS = ("read_project_config_request", "write_project_config_request")
# Hash the entire canonical JSON vector, not a path supplied by the caller. In
# particular, never accept arbitrary passthrough config keys or a partial run.
VECTORS = {
    "project": "1af773db01a9557917ef665615f81add0a3a4533a5a846552136aa4967556ad8",
    "project-edit": "96b5db126b5586bbe581acfad9165aae232524da1ab00f829b11bb432a3818b4",
}
SEED_BYTES = b"{}\n"
SEED_TIME = 1_700_000_000_000
SEED_FILE = {"config": {}, "sha256": hashlib.sha256(SEED_BYTES).hexdigest(),
             "revision": {"mtimeMs": SEED_TIME, "size": len(SEED_BYTES)}}


def reviewed(requests: Sequence[Mapping[str, Any]]) -> str | None:
    try:
        canonical = json.dumps(requests, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        return next((name for name, expected in VECTORS.items() if expected == digest), None)
    except (TypeError, ValueError):
        return None


def restart_index(requests: Sequence[Mapping[str, Any]]) -> int:
    return next(i for i, request in enumerate(requests) if request["message"]["requestId"] == RESTART_BEFORE)


class Recorder:
    """Shared across both processes, so replacing an ID or timestamp stays visible."""

    def __init__(self, root: Path):
        self.project = root / "project"
        self.ids: dict[str, dict[Any, int]] = {}

    def seed(self) -> dict[str, Any]:
        if self.project.is_symlink() or not self.project.is_dir():
            raise ValueError("invalid temporary project directory")
        with (self.project / "paseo.json").open("xb") as stream:
            stream.write(SEED_BYTES)
            stream.flush()
            os.utime(stream.fileno(), ns=(SEED_TIME * 1_000_000,) * 2)
        seeded = self._normalize(self._snapshot())
        if seeded != SEED_FILE:
            raise ValueError("temporary project seed mismatch")
        return seeded

    def bind(self, request: Mapping[str, Any]) -> Mapping[str, Any]:
        message = request.get("message")
        if not message:
            return request  # local hello
        fields = {k: str(self.project) if k in ("cwd", "repoRoot") and v == ROOT else v
                  for k, v in message.items()}
        return {**request, "message": fields}

    def _alias(self, kind: str, value: Any) -> str:
        aliases = self.ids.setdefault(kind, {})
        return f"<{kind}:{aliases.setdefault(value, len(aliases) + 1)}>"

    def _normalize(self, value: Any, key: str = "") -> Any:
        if isinstance(value, dict):
            return {k: self._normalize(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [self._normalize(v) for v in value]
        if key == "mtimeMs" and type(value) in (float, int) and value > 0:
            return SEED_TIME if value == SEED_TIME else self._alias("mtime", value)
        if not isinstance(value, str):
            return value
        if key == "serverId" and value:
            return self._alias("server", value)
        if key == "projectId" and re.fullmatch(r"prj_[a-f0-9]+", value):
            return "prj_" + self._alias(f"hex{len(value) - 4}", value)
        if key in ("repoRoot", "projectRootPath", "projectKey") and value == str(self.project):
            return ROOT
        if key == "projectKey":
            match = re.fullmatch(r"host:([^:]+):" + re.escape(str(self.project)), value)
            if match:
                return f"host:{self._alias('server', match[1])}:{ROOT}"
        return value

    def _snapshot(self) -> dict[str, Any] | None:
        if self.project.is_symlink() or not self.project.is_dir():
            raise ValueError("invalid temporary project directory")
        try:
            fd = os.open(self.project / "paseo.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 4096:
                raise ValueError("unexpected project config file")
            raw = stream.read(4097)
            if len(raw) != info.st_size or os.fstat(fd).st_mtime_ns != info.st_mtime_ns:
                raise ValueError("project config changed while observing it")
        config = json.loads(raw)
        if config not in ({}, {"worktree": {}}):
            raise ValueError("unreviewed project config")
        # Match Node fs.Stats.mtimeMs, including fractional milliseconds.
        sec, ns = divmod(info.st_mtime_ns, 1_000_000_000)
        return {"config": config, "sha256": hashlib.sha256(raw).hexdigest(),
                "revision": {"size": info.st_size, "mtimeMs": sec * 1000 + ns / 1_000_000}}

    def observe(self, method: str | None, record: dict[str, Any]) -> dict[str, Any]:
        if method in CONFIG_METHODS:
            record["file_after"] = self._snapshot()
        normalized = self._normalize(record)
        if str(self.project.parent) in json.dumps(normalized, ensure_ascii=False):
            raise ValueError("unrecognized temporary path in project capture")
        return normalized


def _matches(pattern: str, value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def _revision(value: Any) -> bool:
    return (isinstance(value, dict) and set(value) == {"mtimeMs", "size"}
            and (value["mtimeMs"] == SEED_TIME or _matches(r"<mtime:[1-9]\d*>", value["mtimeMs"]))
            and type(value["size"]) is int and value["size"] >= 0)


def _file(value: Any) -> bool:
    return value is None or (isinstance(value, dict) and set(value) == {"config", "revision", "sha256"}
                             and value["config"] in ({}, {"worktree": {}})
                             and _revision(value["revision"]) and _matches("[a-f0-9]{64}", value["sha256"]))


def _descriptor(value: Any) -> bool:
    return (isinstance(value, dict) and value.get("projectRootPath") == ROOT
            and _matches(r"prj_<hex[1-9]\d*:[1-9]\d*>", value.get("projectId"))
            and _matches(r"(?:host:<server:[1-9]\d*>:)?<project>", value.get("projectKey")))


def valid_response(record: Mapping[str, Any], method: str | None) -> bool:
    """Require actual evidence, not agreement: two valid revisions may differ."""
    message = record["message"]["message"]
    payload = message["payload"]
    if (method in CONFIG_METHODS) != ("file_after" in record) or not _file(record.get("file_after")):
        return False
    if method is None:
        return _matches(r"<server:[1-9]\d*>", payload.get("serverId")) and "requestId" not in payload
    if message["type"] == "rpc_error":
        return True
    if method == "project.list.request":
        projects = payload.get("projects")
        return isinstance(projects, list) and all(_descriptor(p) for p in projects)
    if method == "project.add.request":
        return payload.get("project", ...) is None or _descriptor(payload.get("project"))
    if payload.get("repoRoot") != ROOT or not isinstance(payload.get("ok"), bool):
        return False
    if payload["ok"]:
        return (payload.get("error") is None and payload.get("config", ...) in (None, {}, {"worktree": {}})
                and (payload.get("revision", ...) is None or _revision(payload.get("revision"))))
    error = payload.get("error")
    if not isinstance(error, dict) or not isinstance(error.get("code"), str):
        return False
    return (error["code"] != "stale_project_config" or error.get("currentRevision", ...) is None
            or _revision(error.get("currentRevision")))


def observation(record: Mapping[str, Any]) -> dict[str, Any]:
    """Summarize only validated synthetic paths/identities, revisions and file bytes."""
    message = record["message"]["message"]
    payload = message["payload"]
    result = {}
    if "file_after" in record:
        result["file_after"] = record["file_after"]
        if payload.get("ok") is True and message["type"] != "rpc_error":
            result.update(config=payload["config"], revision=payload["revision"])
    if message["type"] == "project.add.response":
        projects = [payload["project"]] if payload["project"] is not None else []
        if payload.get("errorCode", ...) is None:
            result["errorCode"] = None
    elif message["type"] == "project.list.response":
        projects = payload["projects"]
    else:
        return result
    result["projects"] = [{key: p[key] for key in ("projectId", "projectKey")} for p in projects]
    return result


def retry_summary(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """A controlled second attempt; do not infer retryable or an automatic retry."""
    requests = {r["message"]["message"]["requestId"]: r["message"]["message"] for r in records[2::2]}
    replies = {r["message"]["message"]["payload"]["requestId"]: r for r in records[3::2]}

    def matches_file(name: str) -> bool:
        record = replies[name]
        file = record["file_after"]
        result = observation(record)
        return file is not None and all(file[k] == result.get(k) for k in ("config", "revision"))

    stale = replies["edit-stale"]
    conflict = stale["message"]["message"]["payload"].get("error")
    retry = requests["edit-retry"]
    saved = replies["edit-retry"]["file_after"]
    return {
        "initial_read_matches_file": matches_file("edit-read-seed"),
        "stale_preserved_seed": stale["file_after"] == SEED_FILE == replies["edit-read-retained"]["file_after"],
        "reported_revision_matches_retry": (
            conflict["currentRevision"] == retry["expectedRevision"]
            if isinstance(conflict, dict) and conflict.get("code") == "stale_project_config" else None
        ),
        "retry_saved_edit": (saved is not None and saved["config"] == retry["config"]
                             and saved["revision"] != SEED_FILE["revision"] and matches_file("edit-retry")),
        "final_read_matches_file": matches_file("edit-read-final"),
    }


def restart_summary(records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Compare across processes on one side. No pre-restart value => no retention claim."""
    servers = []
    by_id = {}
    for response in records[1::2]:
        payload = response["message"]["message"]["payload"]
        if "requestId" not in payload:
            servers.append(payload["serverId"])
        else:
            by_id[payload["requestId"]] = response
    added = observation(by_id["project-add"]).get("projects", [])
    listed = observation(by_id[RESTART_BEFORE]).get("projects", [])
    before = observation(by_id["project-read-retained"])
    after = observation(by_id["project-read-restarted"])
    previous = before["file_after"]
    current = after["file_after"]
    return {
        "same_server_id": servers[0] == servers[1],
        "same_project_id": any(p["projectId"] == added[0]["projectId"] for p in listed) if added else None,
        "same_project_key": any(p["projectKey"] == added[0]["projectKey"] for p in listed) if added else None,
        "file_present_before": previous is not None, "file_present_after": current is not None,
        "same_file_content_and_revision": previous == current if previous is not None else None,
        "same_api_config_and_revision": (
            all(before[k] == after.get(k) for k in ("config", "revision"))
            if before.get("config") is not None and before.get("revision") is not None else None
        ),
    }
