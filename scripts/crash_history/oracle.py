"""RP-9O: independent numbered truth, durable prefix and bounded page checks."""
from dataclasses import dataclass
import json

from benchlib.real import PaseoSession
from benchlib.websocket import WebSocketError
from cli_history.oracle import CheckError, check_cursor, message, require


INTERRUPT_AFTER = 13


@dataclass(frozen=True)
class Record:
    turn: str
    kind: str
    text: str

    def check(self, row, seq, source):
        require(row.get("turnId") == self.turn and row.get("provider") == "pi"
                and message(row.get("item"), seq) == (self.kind, self.text),
                f"{source} row mismatch seq={seq}")


def fixture(number, turn, count):
    return [Record(turn, "user_message", f"round {number:02}")] + [
        Record(turn, "assistant_message", f"answer {number:02}.{part:02}")
        for part in range(1, count + 1)]


class Subscriber(PaseoSession):
    """The subscription is live before the prompt, not a history replay."""
    epoch = None
    push_only = 0

    def _event(self, payload):
        if self.events.full():
            raise WebSocketError("event_overflow")
        self.events.put_nowait(payload)

    async def subscribe(self, agent):
        self.agent_id = agent
        ack = await self.request({"type": "agent.timeline.set_subscription.request",
                                  "agentIds": [agent]})
        self.sub = ack.get("subscriptionId")
        require(ack.get("agentIds") == [agent] and isinstance(self.sub, str) and self.sub,
                "wrong subscription")

    async def receive(self, kind):
        payload = await self.next_event()
        event = payload["event"]
        require(payload.get("agentId") == self.agent_id and payload.get("subscriptionId") == self.sub
                and event.get("provider") == "pi" and event.get("type") == kind,
                f"unexpected stream event waiting for {kind}")
        return payload

    async def marker(self, kind, turn):
        payload = await self.receive(kind)
        require(payload["event"].get("turnId") == turn and payload.get("seq") is None,
                f"invalid push-only {kind}")
        self.push_only += 1

    async def send(self, number, offset, *, interrupt=False):
        ack = await self.request({"type": "send_agent_message_request", "agentId": self.agent_id,
                                  "messageId": f"prompt-{number}", "text": f"round {number:02}"})
        require(ack.get("agentId") == self.agent_id and ack.get("accepted") is True,
                "prompt not accepted")
        first = await self.receive("timeline")
        turn = first["event"].get("turnId")
        require(isinstance(turn, str) and turn, "missing turn id")
        expected = fixture(number, turn, INTERRUPT_AFTER if interrupt else 41)
        for index, record in enumerate(expected):
            payload = first if not index else await self.receive("timeline")
            seq = offset + index + 1
            if self.epoch is None:
                self.epoch = payload.get("epoch")
            require(isinstance(self.epoch, str) and self.epoch and self.epoch == payload.get("epoch")
                    and type(payload.get("seq")) is int and payload["seq"] == seq,
                    f"wrong live sequence or epoch seq={seq}")
            record.check(payload["event"], seq, "live")
            if not index:
                await self.marker("turn_started", turn)
        if not interrupt:
            await self.marker("turn_completed", turn)
        return expected


@dataclass(frozen=True)
class Snapshot:
    prefix: bytes
    rows: list
    partial_bytes: int


def snapshot(data, committed, previous=b"", pending=()):
    """Only newline-terminated rows survive. Never trim to the shorter reader."""
    require(data.startswith(previous), "previous disk prefix changed")
    end = data.rfind(b"\n") + 1
    parts = data[:end].split(b"\n")[:-1]
    count = len(parts)
    require(len(committed) <= count <= len(committed) + len(pending),
            f"disk count={count} committed={len(committed)} pending={len(pending)}")
    require(end == len(data) or count < len(committed) + len(pending), "unexpected partial row")
    allowed = [*committed, *pending]
    rows = []
    for seq, line in enumerate(parts, 1):
        try:
            row = json.loads(line)
        except ValueError:
            raise CheckError(f"invalid complete row seq={seq}") from None
        require(isinstance(row, dict) and type(row.get("seq")) is int and row["seq"] == seq,
                f"wrong disk sequence seq={seq}")
        allowed[seq - 1].check(row, seq, "disk")
        rows.append(row)
    return Snapshot(data[:end], rows, len(data) - end)


async def pages(session, agent, rows, projection, width):
    """No merged spans, tools or oversized items: one entry per raw sequence."""
    total = len(rows)
    cursor = None
    for stop in range(total, 0, -width):
        start = max(0, stop - width)
        direction = "tail" if cursor is None else "before"
        request = {"type": "fetch_agent_timeline_request", "agentId": agent,
                   "direction": direction, "projection": projection, "limit": width}
        if cursor is not None:
            request["cursor"] = cursor
        page = await session.request(request)
        epoch = page.get("epoch")
        label = f"{projection} {direction} seq={start + 1}..{stop}"
        require(page.get("agentId") == agent and page.get("direction") == direction
                and page.get("projection") == projection and isinstance(epoch, str) and epoch
                and (cursor is None or cursor["epoch"] == epoch)
                and all(page.get(key) is False for key in ("reset", "gap", "staleCursor")),
                label + " context changed")
        require(page.get("window") == {"minSeq": 1, "maxSeq": total, "nextSeq": total + 1}
                and page.get("hasOlder") is (start > 0) and page.get("hasNewer") is (stop < total),
                label + " window mismatch")
        check_cursor(page.get("startCursor"), epoch, start + 1, label + " start")
        check_cursor(page.get("endCursor"), epoch, stop, label + " end")
        entries = page.get("entries")
        require(isinstance(entries, list) and len(entries) == stop - start, label + " wrong size")
        for seq, entry in enumerate(entries, start + 1):
            raw = rows[seq - 1]
            require(all(type(entry.get(k)) is int and entry[k] == seq for k in ("seqStart", "seqEnd"))
                    and all(entry.get(k) == raw[k] for k in ("turnId", "provider", "item")),
                    f"{label} mismatch seq={seq}")
        cursor = page["startCursor"]
    return (total + width - 1) // width
