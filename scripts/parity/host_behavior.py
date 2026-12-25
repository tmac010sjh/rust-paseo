"""Read the isolated daemon's own directory. Never register or connect to a host."""
from __future__ import annotations

import socket
from typing import Any, Mapping, Sequence

if __package__:
    from . import workspace_relations as workspace
else:
    import workspace_relations as workspace

SUITE = "hosts"
VECTOR = "7c21926743f643652d749aac3b5ece1012c9e03749597a944f3d08a26d952b65"
LIST = "hosts.list.request"
REPLY = "hosts.list.response"
UNSUPPORTED = "Host directory observation subscriptions are not integrated yet"
SERVER = "<self-server>"
LABEL = "<local-hostname>"
SOURCE = "<local-source>"


def reviewed(requests: Sequence[Mapping[str, Any]]) -> bool:
    try:
        return workspace._digest(requests) == VECTOR
    except (TypeError, ValueError):
        return False


def reserved(method: Any) -> bool:
    return isinstance(method, str) and method.startswith("hosts.")


def _identifier(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip()) and not value.startswith("<")


def check_identity(info: dict, side: str, *, live: bool) -> tuple[str, str]:
    """Verify identity before aliasing. Replay checks aliases without consulting the host."""
    server = info["serverId"]
    label = socket.gethostname() if live else LABEL
    if not (_identifier(server) if live else server == SERVER):
        raise ValueError("invalid server identity")
    if (side == "node" or "hostname" in info) and info.get("hostname") != label:
        raise ValueError("unexpected server hostname")
    if "sourceId" in info:
        if not (_identifier(info["sourceId"]) if live else info["sourceId"] == SOURCE):
            raise ValueError("invalid source identity")
    if live:
        if "sourceId" in info:
            info["sourceId"] = SOURCE
        if "hostname" in info:
            info["hostname"] = LABEL
        info["serverId"] = SERVER
    return server, label


def check(records: list, side: str, *, live: bool = False) -> None:
    server, label = check_identity(records[1]["message"]["message"]["payload"], side, live=live)
    issued = set()
    for sent, received in zip(records[2::2], records[3::2], strict=True):
        request = sent["message"]["message"]
        observing = request.get("observe") is True
        reply = received["message"]["message"]
        if set(reply) != {"type", "payload"} or set(received["message"]) != {"type", "message"}:
            raise ValueError("unexpected host reply fields")
        payload = reply["payload"]
        if side == "rust" and observing and reply["type"] == "rpc_error":
            if payload != {"requestId": request["requestId"], "requestType": LIST,
                           "code": "UNSUPPORTED_REQUEST", "error": UNSUPPORTED}:
                raise ValueError("unreviewed observation failure")
            continue
        keys = {"requestId", "directory"}
        if observing:
            keys.add("subscriptionId")
            subscription = payload["subscriptionId"]
            alias = f"<host-subscription:{len(issued) + 1}>"
            if not (_identifier(subscription) if live else subscription == alias) or subscription in issued:
                raise ValueError("invalid or repeated subscription")
            issued.add(subscription)
            if live:
                payload["subscriptionId"] = alias
        if (reply["type"] != REPLY or set(payload) != keys or payload["requestId"] != request["requestId"]
                or payload["directory"] != {"self": {"serverId": server, "label": label}, "hosts": []}):
            raise ValueError("invalid empty directory or self identity")
        if live:
            payload["directory"]["self"] = {"serverId": SERVER, "label": LABEL}


def observation(record: Mapping[str, Any]) -> dict[str, Any]:
    reply = record["message"]["message"]
    if reply["type"] != REPLY:
        return {}
    payload = reply["payload"]
    result = {"directory": payload["directory"]}
    if "subscriptionId" in payload:
        result["subscriptionId"] = payload["subscriptionId"]
    return result
