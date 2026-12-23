"""Ordered message oracle for the RP-9E offline upgrade drill."""
import hashlib

from cli_history.oracle import CLI_PAGE, compare, duplicate_boundary, require, ws_history


STAGES = (("old", range(101, 125)), ("candidate", range(201, 204)), ("rollback", range(301, 304)))


def turn(phase, number):
    """Expected public items, independent of daemon replies and captured logs."""
    messages = [{"type": "user_message", "messageId": f"upgrade-{phase}-{number}",
                 "text": f"turn {number}"}]
    for part in range(1, 9):
        text = "重复回复" if part in (6, 7) else f"reply {number}.{part}"
        messages.append({"type": "assistant_message", "messageId": f"offline-{number}-{part}",
                         "text": text})
    return messages


def check_items(label, expected, items):
    require(isinstance(items, list) and len(items) == len(expected), f"{label} item count")
    for index, (want, got) in enumerate(zip(expected, items)):
        require(isinstance(got, dict), f"{label} invalid item index={index}")
        for key in ("messageId", "type", "text"):
            require(got.get(key) == want[key], f"{label} wrong {key} index={index}")


class CheckedPages:
    """Check IDs before the shared cursor oracle reduces items to (type, text)."""

    def __init__(self, session, expected):
        self.session = session
        self.expected = expected
        self.stop = len(expected)

    async def request(self, request):
        page = await self.session.request(request)
        entries = page["entries"]
        start = self.stop - len(entries)
        require(start >= 0, "extra history entries")
        check_items(f"ws width={request['limit']} range=[{start},{self.stop})",
                    self.expected[start:self.stop], [entry["item"] for entry in entries])
        self.stop = start
        return page


class History:
    def __init__(self, agent):
        self.agent = agent
        self.expected = []
        self.anchors = []

    async def snapshot(self, session, logs):
        total = len(self.expected)
        pages = {}
        for width in (17, CLI_PAGE):
            checked = CheckedPages(session, self.expected)
            rows, anchors, pages[width] = await ws_history(checked, self.agent, width, total)
            require(checked.stop == 0, "history incomplete")
            # First traversal after a write: preserve the prior prefix. On a
            # cold read or a different page width this compares every anchor.
            compare("seqStart", self.anchors, anchors[:len(self.anchors)])
            self.anchors = anchors

        stats = {"items": total, "pages": pages}
        if total:
            stats["duplicate_boundary"] = duplicate_boundary(rows, self.anchors)
        stats["same_text_pairs"] = sum(a == b for a, b in zip(rows, rows[1:]))
        tails = [CLI_PAGE - 1, CLI_PAGE, CLI_PAGE + 1]
        for tail in (None, *tails):
            payload = await logs(tail)
            require(payload.get("agentId") == self.agent, "logs agent mismatch")
            suffix = self.expected if tail is None else self.expected[-tail:]
            check_items(f"logs tail={tail}", suffix, payload.get("items"))
            if tail is None:
                ids = [item["messageId"] for item in payload["items"]]
                require(len(set(ids)) == total, "duplicate message ID")
                stats.update(unique_ids=len(ids), id_order_sha256=hashlib.sha256(
                    "\n".join(ids).encode()).hexdigest())
        stats["cli_tails"] = tails
        return stats
