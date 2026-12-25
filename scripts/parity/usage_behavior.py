"""Only the reviewed no-source fixture. Normal daemons can discover accounts even without --refresh."""
from __future__ import annotations

from datetime import datetime
import json
import re

if __package__:
    from . import host_behavior as hosts, workspace_relations as workspace
else:
    import host_behavior as hosts
    import workspace_relations as workspace

SUITE = "usage"
LIST = "usage.list_reports.request"
LEGACY = "provider.usage.list.request"
REPLY = "usage.list_reports.response"
LEGACY_REPLY = "provider.usage.list.response"
FEATURES = ("usageSources", "usageReportUpdates", "usageSetting", "providerUsageList")
VECTOR = "fb8bba7e0d220161ce9071e31b79eaec72c28e292acf3b60f6a7725d76308cd9"
CONFLICT = "agentId and reportIds cannot be combined"
PUBLIC_ERRORS = {CONFLICT, *("Unknown agent: " + x for x in ("", "rp5l-absent", "rp5l-other"))}
UTC = "<iso-utc-millis>"


def reviewed(requests):
    try:
        return workspace._digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def reserved(method):
    return isinstance(method, str) and method.startswith(("usage.", "provider.usage."))


def check_journal(lines, queries):
    """Match each independent Pino method and handler field projection, not just the count."""
    if len(lines) != len(queries) * 2:
        raise ValueError("unexpected usage traffic")
    for method, encoded, query in zip(lines[::2], lines[1::2], queries, strict=True):
        fields = {k: v for k, v in query.items() if k not in ("type", "requestId")}
        if (method != query["type"] or method not in (LIST, LEGACY)
                or workspace._digest(json.loads(encoded)) != workspace._digest(fields)):
            raise ValueError("unexpected usage query")


def feature(records):
    flags = records[1]["message"]["message"]["payload"]["features"]
    if not isinstance(flags, dict):
        raise ValueError("invalid usage features")
    return {key: flags[key] for key in FEATURES if key in flags}


def list_error(request):
    if "agentId" in request:
        return CONFLICT if "reportIds" in request else "Unknown agent: " + request["agentId"]
    return None


def check(records, side, *, live=False):
    hosts.check_identity(records[1]["message"]["message"]["payload"], side, live=live)
    flags = feature(records)
    if any(type(v) is not bool for v in flags.values()) or (side == "node" and flags != dict.fromkeys(FEATURES, True)):
        raise ValueError("unexpected usage gate")
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        req = sent["message"]["message"]
        msg = received["message"]["message"]
        if side == "rust" and msg["type"] == "rpc_error":
            tag = "rpc_error"
            fields = {"requestType": req["type"], "code": "INVALID_REQUEST", "error": "Invalid session request"}
        elif req["type"] == LEGACY:
            tag = LEGACY_REPLY
            fields = {"providers": [], "fetchedAt": UTC}
            if live:
                stamp = msg["payload"]["fetchedAt"]
                if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z", stamp):
                    raise ValueError("invalid legacy usage timestamp")
                datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S.%fZ")
                msg["payload"]["fetchedAt"] = UTC
        else:
            # Any update would be the first correlated frame and must fail the
            # one-response probe. The completion payload has no reports array.
            tag = REPLY
            fields = {"error": list_error(req)}
        expected = {"direction": "response", "message": {"type": "session", "message": {
            "type": tag, "payload": {"requestId": req["requestId"], **fields}}}}
        if received != expected:
            raise ValueError("unreviewed usage reply or report data")


def repair_action(item):
    prefix = "补齐请求解码和授权分发，避免在进入处理器前返回 INVALID_REQUEST。"
    fields = item["request_fields"]
    if item["method"] == LEGACY:
        return prefix + "旧版 provider.usage.list.response 返回 providers:[] 和 UTC 毫秒 fetchedAt，不套用新流的完成帧。"
    if "agentId" in fields and "reportIds" in fields:
        return prefix + "按字段存在性先拒绝冲突（含空串与空数组），在 usage.list_reports.response 的 error 返回互斥诊断。"
    if "agentId" in fields:
        return prefix + "保留空串和缺失的区别，找不到 Agent 时以类型化 error 返回 Unknown agent: <id>，不回退主机查询。"
    return prefix + ("未知报告 ID 不产生更新；" if "reportIds" in fields else "无用量源时不要生成报告；") + (
        "直接发 usage.list_reports.response，保留 error:null、不附 reports。独立验证真实更新流后再声明 usageSources。")
