"""Independent, read-only timeline observer and ordered CLI follow checks."""
import asyncio
import json

from benchlib.real import PaseoSession
from benchlib.websocket import WebSocketError


class CheckError(Exception):
    """Only report fixed labels and counts, not frames or command output."""


def require(condition, label):
    if not condition:
        raise CheckError(label)


def subscription(ack, agent):
    key = ack.get("subscriptionId")
    require(ack.get("agentIds") == [agent] and isinstance(key, str) and key,
            "invalid timeline subscription")
    return key


class Observer(PaseoSession):
    async def subscribe(self, agent):
        self.agent_id = agent
        self.epoch = None
        self.rows = []
        self.turns = set()
        self.seq_by_id = {}
        ack = await self.request({"type": "agent.timeline.set_subscription.request",
                                  "agentIds": [agent]})
        self.sub = subscription(ack, agent)

    def _event(self, payload):
        event = payload.get("event")
        if payload.get("agentId") != self.agent_id or not isinstance(event, dict):
            raise WebSocketError("unexpected_stream_event")
        if event.get("type") == "turn_started":
            return
        if self.events.full():
            raise WebSocketError("observer_overflow")
        self.events.put_nowait(payload)

    async def message(self, role, text, prompt_id=None):
        payload = await self.next_event()
        seq = len(self.rows) + 1
        event = payload["event"]
        if seq == 1:
            self.epoch = payload.get("epoch")
            require(isinstance(self.epoch, str) and self.epoch, "missing epoch")
        require(payload.get("subscriptionId") == self.sub and payload.get("epoch") == self.epoch
                and type(payload.get("seq")) is int and payload["seq"] == seq
                and event.get("type") == "timeline" and event.get("provider") == "pi",
                f"WS stream mismatch seq={seq}")
        item, turn = event["item"], event["turnId"]
        key = item.get("messageId")
        require(item.get("type") == role and item.get("text") == text
                and isinstance(key, str) and key and key not in self.seq_by_id,
                f"WS message mismatch seq={seq}")
        self.seq_by_id[key] = seq
        if prompt_id is not None:
            require(key == prompt_id and isinstance(turn, str) and turn and turn not in self.turns,
                    f"WS prompt identity seq={seq}")
            self.turns.add(turn)
        else:
            require(turn == self.rows[-1]["event"]["turnId"], f"WS wrong reply turn seq={seq}")
            terminal = (await self.next_event())["event"]
            require(terminal.get("type") == "turn_completed" and terminal.get("turnId") == turn,
                    f"WS missing normal completion seq={seq}")
        self.rows.append(payload)

    def check_page(self, page, count):
        """One unmerged entry per fixture message. Never deduplicate by text."""
        expected = self.rows[-count:]
        require(page["agentId"] == self.agent_id and page["epoch"] == self.epoch
                and page["projection"] == "projected" and page["direction"] == "tail"
                and all(page[k] is False for k in ("reset", "staleCursor", "gap", "hasNewer"))
                and page["hasOlder"] is (count < len(self.rows)), "invalid history context")
        for cursor, row in (("startCursor", expected[0]), ("endCursor", expected[-1])):
            require(page[cursor] == {"epoch": self.epoch, "seq": row["seq"]}, f"wrong {cursor}")
        require(len(page["entries"]) == count, "history size mismatch")
        for entry, row in zip(page["entries"], expected):
            seq, event = row["seq"], row["event"]
            require(entry["seqStart"] == entry["seqEnd"] == seq
                    and entry["turnId"] == event["turnId"] and entry["item"] == event["item"],
                    f"history/WS mismatch seq={seq}")

    def check_overlap(self, page, buffered, sub, tail):
        # --tail 0 still acquires a one-item snapshot, but must print none of it.
        self.check_page(page, max(1, tail))
        require(len(buffered) == 2, "expected a full turn buffered before history")
        for frame, row in zip(buffered, self.rows[-2:]):
            require(frame["subscriptionId"] == sub and all(frame[k] == row[k] for k in
                    ("agentId", "epoch", "seq", "event")), "buffered turn/WS mismatch")
        overlap = [p["seq"] for p in buffered if p["seq"] >= page["startCursor"]["seq"]]
        require(overlap and overlap[-1] == page["endCursor"]["seq"], "no actual overlap")
        return overlap

    async def read_cli(self, cli, start):
        """Map JSONL message IDs back to WS sequence numbers in arrival order."""
        received = []
        for row in self.rows[start:]:
            label = f"CLI/WS expected seq={row['seq']}"
            try:
                line = await asyncio.wait_for(cli.stdout.readline(), 5)
            except TimeoutError:
                raise CheckError(f"{label} timed out") from None
            require(line.endswith(b"\n"), f"{label} early EOF or partial line")
            item = json.loads(line)
            require(isinstance(item, dict) and isinstance(item.get("messageId"), str),
                    f"{label} missing message ID")
            seq = self.seq_by_id.get(item["messageId"])
            require(seq == row["seq"], f"{label} actual seq={seq}")
            require(item == row["event"]["item"], f"{label} changed item")
            received.append(seq)
        require(cli.returncode is None, "follower exited before stop signal")
        return received
