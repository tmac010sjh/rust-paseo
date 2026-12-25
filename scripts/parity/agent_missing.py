"""Missing-Agent controls. Never mix these requests with a seeded or external daemon."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Mapping, Sequence
from uuid import UUID

if __package__:
    from . import workspace_relations as workspace
else:
    import workspace_relations as workspace

SUITE = "agent-missing"
VECTOR = "472389158c807d46c6d23e191ec39bb38f9b667e0978b40c087292645f9c4c59"
ABSENT_UUID = "50500000-0038-4000-8000-000000000001"
SEND = "send_agent_message_request"
WAIT = "wait_for_finish_request"
FETCH = "fetch_agent_request"
QUEUE = ("agent.queue.withdraw.request", "agent.queue.promote.request")
CONFIG = ("set_agent_mode_request", "set_agent_model_request", "set_agent_thinking_request",
          "set_agent_feature_request", "agent.config.apply.request")
# fetch_agent and queue.sync are also valid read controls in the independent empty-home suite.
RESERVED = (SEND, WAIT, *QUEUE, *CONFIG, "cancel_agent_request", "agent.background_work.list.request",
            "agent.rewind.request", "agent.detach.request", "update_agent_request", "agent.metadata.update.request",
            "refresh_agent_request", "archive_agent_request", "close_items_request", "delete_agent_request")
PUBLIC_CODES = ("agent_refresh_failed", "handler_error")
PUBLIC_ERRORS = (
    f"Agent not found: {ABSENT_UUID}", f"Unknown agent '{ABSENT_UUID}'", "Agent rp5l-absent not found",
    "Message must contain 1..1048576 text bytes", "Nothing to update (provide name and/or labels)",
    "requireAgent: agentId must be a UUID", "Request failed: archiveAgent: agentId must be a UUID",
    f"Request failed: Unknown agent '{ABSENT_UUID}'",
)
REPLIES = {"delete_agent_request": "agent_deleted", "archive_agent_request": "agent_archived"}
BEFORE = {key: f"Failed to {action}: Agent not found: rp5l-absent" for key, action in {
    "update-name": "update agent", "mode": "set agent mode", "model-clear": "set agent model",
    "thinking-clear": "set agent thinking option", "feature": "set agent feature",
    "config-empty": "apply agent config", "config-clear": "apply agent config",
}.items()}
# Each post-reply window ends at the very next fetch response. The events themselves have no ID for correlation.
AFTER = {"refresh": "Failed to refresh agent: Agent not found: rp5l-absent",
         "archive": "Error: archiveAgent: agentId must be a UUID",
         "archive-uuid": f"Error: Unknown agent '{ABSENT_UUID}'"}
BARRIERS = {"after-edits": "refresh", "after-archive": "archive", "after-archive-uuid": "archive-uuid"}


def reviewed(requests: Sequence[Mapping[str, Any]]) -> bool:
    try:
        return workspace._digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def _frame(key: str, event_id: str, timestamp: str) -> dict:
    return {"type": "session", "message": {"type": "activity_log", "payload": {
        "type": "error", "content": BEFORE.get(key) or AFTER[key], "id": event_id, "timestamp": timestamp,
    }}}


def _alias(key: str) -> dict:
    return _frame(key, f"<activity:{key}>", "<utc-ms>")


class ActivityWindow:
    """One optional activity event at a specific position, never a general push drain."""

    def __init__(self, request_id: str):
        self.key = BARRIERS.get(request_id, request_id)
        self.events: list[dict] = []

    def observe(self, frame: dict) -> None:
        payload = frame["message"].get("payload")
        if self.events or not isinstance(payload, dict):
            raise ValueError("duplicate or malformed activity")
        event_id, stamp = payload.get("id"), payload.get("timestamp")
        if (not isinstance(event_id, str) or str(UUID(event_id)) != event_id or UUID(event_id).version != 4
                or not isinstance(stamp, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", stamp)
                or frame != _frame(self.key, event_id, stamp)):
            raise ValueError("unexpected activity")
        datetime.fromisoformat(stamp[:-1])
        self.events.append(_alias(self.key))

    def attach(self, records: list, reply: dict) -> None:
        if self.key in AFTER:
            # The previous response precedes the current outgoing request in records.
            records[-2]["events_after"] = self.events
        else:
            reply["events_before"] = self.events


def check_control(request: dict, record: dict) -> None:
    """Fail before sending another control if an absent target or rejection isn't established."""
    if request["type"] not in (FETCH, SEND):
        return
    envelope = record.get("message")
    reply = envelope.get("message") if isinstance(envelope, dict) else None
    payload = reply.get("payload") if isinstance(reply, dict) else None
    if (not isinstance(payload, dict) or envelope.get("type") != "session" or "requestId" in envelope
            or "requestId" in reply or payload.get("requestId") != request["requestId"]):
        raise ValueError("missing or ambiguous control reply")
    if request["type"] == FETCH:
        if reply.get("type") != "fetch_agent_response" or payload != {
                "requestId": request["requestId"], "agent": None, "project": None, "error": None}:
            raise ValueError("absent target unexpectedly visible or unverified")
        return
    if (reply.get("type") != "send_agent_message_response" or payload.get("agentId") != request["agentId"]
            or payload.get("accepted") is not False or "deliveryStatus" in payload
            or not isinstance(payload.get("error"), str) or not payload["error"].strip()):
        raise ValueError("unverified send rejection")


def validate_pair(request: dict, record: dict, side: str) -> None:
    key = request["requestId"]
    field = "events_before" if key in BEFORE else "events_after" if key in AFTER else None
    if set(record) != ({"direction", "message", field} if field else {"direction", "message"}):
        raise ValueError("unexpected activity window")
    if field and record[field] != [_alias(key)] and not (side == "rust" and record[field] == []):
        raise ValueError("invalid activity evidence")
    reply = record["message"]["message"]
    payload = reply["payload"]
    check_control(request, record)
    if reply.get("type") == "rpc_error":
        if payload.get("requestType") != request["type"] or not isinstance(payload.get("code"), str):
            raise ValueError("invalid error identity")
        return
    if request["type"] not in (WAIT, FETCH, "close_items_request", "agent.queue.sync.request") and "agentId" not in payload:
        raise ValueError("missing agent identity")
    if request["type"] in QUEUE and "messageId" not in payload:
        raise ValueError("missing queue item identity")
    for name in ("agentId", "messageId"):
        if name in payload and (name not in request or payload[name] != request[name]):
            raise ValueError("mismatched echoed identity")


def observation(record: Mapping[str, Any]) -> dict:
    payload = record["message"]["message"]["payload"]
    result = {name: payload[name] for name in ("accepted", "withdrawn", "promoted")
              if isinstance(payload.get(name), bool)}
    if payload.get("status") == "error":
        result["status"] = "error"
    # Copy only known empty results, not snapshots or message bodies.
    for name in ("final", "lastMessage", "reason", "item", "agent", "project", "metadata"):
        if name in payload and payload[name] is None:
            result[name] = None
    for name in ("agents", "items", "terminals"):
        if isinstance(payload.get(name), list):
            result[name + "_count"] = len(payload[name])
    for field in ("events_before", "events_after"):
        if field in record:
            result[field] = ["activity_log:error"] * len(record[field])
    return result


# Within a peer, compare only the nominated control pairs. Keep the complete
# response including event position and echoed identities, except requestId.
CONTROLS = {
    "send-empty-text": "send", "send-blank-both": "send-blank-id", "send-steer": "send",
    "send-interrupt": "send", "send-queue": "send", "send-keyed": "send-queue",
    "send-repeat": "send-keyed", "send-reuse": "send-keyed", "wait-bounded": "wait",
    "delete-repeat": "delete", "close-missing": "close-empty", "close-uuid": "close-empty",
}


def summary(records: list, changes) -> dict:
    responses = {}
    absent, rejected, before, after = [], [], [], []
    for outgoing, record in zip(records[2::2], records[3::2], strict=True):
        request = outgoing["message"]["message"]
        key = request["requestId"]
        if request["type"] == FETCH:
            absent.append(key)  # Explicit nulls enforced by validate_pair.
        if request["type"] == SEND and record["message"]["message"]["type"] == "send_agent_message_response":
            rejected.append(key)
        if record.get("events_before"):
            before.append(key)
        if record.get("events_after"):
            after.append(key)
        responses[key] = record
    controls = {key: {"base": base, "changes": [change for change in changes(responses[base], responses[key])
                                                if change["path"] != "/message/message/payload/requestId"]}
                for key, base in CONTROLS.items()}
    return {"absent_reads": absent, "typed_send_rejections": rejected,
            "activity_before": before, "activity_after": after, "controls": controls}


def repair(item: dict) -> tuple[str, str]:
    method = item["method"]
    if method == SEND:
        return ("先区分空白标识、缺失的短标识和完整 UUID，再校验正文；复核空正文与重复 messageId 优先级，"
                "保持 accepted=false，禁止为不可见目标入队或启动进程。", "provider_dispatch")
    if method == WAIT:
        return ("与发送共用标识解析，区分空白与未找到；核对有无 timeoutMs 都返回 status=error、final/lastMessage=null。", "cli_rpcs")
    if method in (*QUEUE, "agent.queue.sync.request"):
        return ("对照队列缺失目标诊断与 reason=null；校验撤回/提升回显 messageId 及 false 标记，禁止误报已入队。", "provider_dispatch")
    if method in CONFIG:
        return ("核对空配置、清除 null、单字段与批量配置的缺失目标分支，先推送 activity_log 再返回 accepted=false，勿修改配置。", "v021_agent_config")
    return {
        "cancel_agent_request": ("缺失目标应返回 cancel_agent_response、agent=null 及错误，不抛通用 NOT_FOUND。", "provider_dispatch"),
        "agent.background_work.list.request": ("核对可见性失败时 items=[] 与 error 共存的类型化响应。", "provider_dispatch"),
        "agent.rewind.request": ("按短标识与合法 UUID 区分格式错误和查无对象，核对 ok=false，不修改历史。", "timeline_dispatch"),
        "agent.detach.request": ("核对找不到对象时 accepted=false 和 agentId，勿变更父子关系。", "provider_dispatch"),
        "update_agent_request": ("先校验有无可更新字段；对比空更新与缺失目标改名的 activity_log 差异及 accepted=false。", "provider_dispatch"),
        "agent.metadata.update.request": ("补齐元数据更新的类型化拒绝，保留 metadata=null、accepted=false 及目标 ID。", "v021_agent_config"),
        "refresh_agent_request": ("核对刷新失败的 agent_refresh_failed 回包和后置 activity_log；检查读回仍为空。", "session_dispatch"),
        "archive_agent_request": ("区分 UUID 格式错误与目标缺失，复核 handler_error 后的 activity_log，勿发送成功归档事件。", "cli_rpcs"),
        "close_items_request": ("核对批量关闭逐项失败的处理：空批次和仅含缺失目标都返回两个空数组，不因单项失败中断。", "cli_rpcs"),
        "delete_agent_request": ("核对缺失目标及重复删除的 agent_deleted 回包，回显两个 ID，读回仍为空；不据此推断已有对象删除语义。", "session_dispatch"),
    }[method]
