"""RP-7N: bounded projected history traversal and ordered, redacted comparisons."""
import hashlib
from itertools import zip_longest


TURNS = 24
CLI_PAGE = 200
WIDTHS = (9, 17, CLI_PAGE)


class CheckError(Exception):
    pass


def require(condition, message):
    if not condition:
        raise CheckError(message)


def fixture():
    """Independent of the peer and both readers; keep duplicate occurrences."""
    rows = []
    for turn in range(1, TURNS + 1):
        rows.append(("user_message", f"turn {turn:02}"))
        replies = [f"reply {turn:02}.{part}" for part in range(1, 6)]
        replies.extend(("重复回复", "重复回复", f"reply {turn:02}.8"))
        rows.extend(("assistant_message", text) for text in replies)
    return rows


def duplicate_boundary(rows, anchors):
    """Ensure changes to the fixture cannot silently lose the cross-page case."""
    cut = len(rows) - CLI_PAGE
    require(0 < cut < len(rows) and rows[cut - 1] == rows[cut],
            f"missing repeated message across tail={CLI_PAGE} index={cut}")
    require(anchors[cut - 1] < anchors[cut],
            f"repeated message lost its distinct seqStart index={cut}")
    return {"tail": CLI_PAGE, "seqStart": anchors[cut - 1:cut + 1]}


def summary(row):
    if row is None:
        return "missing"
    if isinstance(row, int):
        return f"seq={row}"
    kind, text = row
    digest = hashlib.sha256(text.encode()).hexdigest()[:12]
    return f"{kind}(chars={len(text)},sha256={digest})"


def compare(label, expected, actual):
    for index, (left, right) in enumerate(zip_longest(expected, actual)):
        if left != right:
            raise CheckError(f"{label} index={index} expected={summary(left)} "
                             f"actual={summary(right)} counts={len(expected)}/{len(actual)}")


def message(item, index):
    require(isinstance(item, dict) and item.get("type") in ("user_message", "assistant_message")
            and isinstance(item.get("text"), str), f"invalid message index={index}")
    return item["type"], item["text"]


def cli_rows(payload, agent):
    require(isinstance(payload, dict) and payload.get("agentId") == agent, "logs agent mismatch")
    require(isinstance(payload.get("items"), list), "logs items missing")
    return [message(item, index) for index, item in enumerate(payload["items"])]


def check_cursor(cursor, epoch, anchor, label):
    if anchor is None:
        require(cursor is None, f"{label} cursor on empty history")
    else:
        require(isinstance(cursor, dict) and cursor.get("epoch") == epoch
                and type(cursor.get("seq")) is int and cursor["seq"] == anchor,
                f"{label} cursor mismatch expected seq={anchor}")


async def ws_history(session, agent, width, total):
    """Walk backwards using only returned cursors. Place pages in chronological order."""
    rows, anchors = [None] * total, [None] * total
    cursor = None
    stop = total
    # Short independent messages: no merged spans or response-size truncation.
    # Bound the number of reads by the fixture, not a possibly broken hasOlder.
    pages = max(1, (total + width - 1) // width)
    for number in range(1, pages + 1):
        start = max(0, stop - width)
        direction = "tail" if cursor is None else "before"
        label = f"page={number} {direction} range=[{start},{stop})"
        request = {"type": "fetch_agent_timeline_request", "agentId": agent,
                   "projection": "projected", "direction": direction, "limit": width}
        if cursor is not None:
            request["cursor"] = cursor
        page = await session.request(request)
        require(page.get("agentId") == agent and page.get("direction") == direction
                and page.get("projection") == "projected", f"{label} response mismatch")
        for flag in ("reset", "staleCursor", "gap"):
            require(page.get(flag) is False, f"{label} unexpected {flag}")
        epoch = page.get("epoch")
        require(isinstance(epoch, str) and epoch and (cursor is None or cursor["epoch"] == epoch),
                f"{label} invalid or changed epoch")
        entries = page.get("entries")
        require(isinstance(entries, list), f"{label} entries missing")
        require(len(entries) == stop - start,
                f"{label} expected={stop - start} entries actual={len(entries)}")
        require(page.get("hasOlder") is (start > 0), f"{label} wrong hasOlder")
        require(page.get("hasNewer") is (cursor is not None), f"{label} wrong hasNewer")
        previous = 0
        for index, entry in enumerate(entries, start):
            require(isinstance(entry, dict), f"{label} invalid entry index={index}")
            seq = entry.get("seqStart")
            require(type(seq) is int and previous < seq < 2**53
                    and (cursor is None or seq < cursor["seq"]),
                    f"{label} invalid or overlapping seqStart index={index}")
            anchors[index] = previous = seq
            rows[index] = message(entry.get("item"), index)
        check_cursor(page.get("startCursor"), epoch, anchors[start] if entries else None, label + " start")
        check_cursor(page.get("endCursor"), epoch, anchors[stop - 1] if entries else None, label + " end")
        cursor = page.get("startCursor")
        stop = start
    return rows, anchors, pages
