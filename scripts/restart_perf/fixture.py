"""Deterministic on-disk histories and independent public-read checks for RP-12E."""
from functools import cache
from hashlib import sha256
import json


CASES = {"empty": (1, 0), "1k": (1, 1000), "10k": (1, 10000), "10k_cli": (1, 10000), "multi": (8, 1250)}
WIDTH = 50
STAMP = "2026-12-01T00:00:00.000Z"


class Failure(Exception):
    """Only put non-sensitive check labels in these exceptions."""


def check(ok, label):
    if not ok:
        raise Failure(label)


def agent(index):
    return f"a12e{index:04d}-0000-4000-8000-000000000001"


def message(index, seq):
    key = f"{index:02d}-{seq:05d}"
    return {"type": "assistant_message", "messageId": f"restart-{key}",
            "text": f"row {key} " + "x" * 128}


@cache
def history(index, rows, split=False):
    lines = []
    for seq in range(1, rows + 1):
        item = message(index, seq)
        if split and seq <= 5000 and seq % 2 == 0:
            item["messageId"] = message(index, seq - 1)["messageId"]
        row = dict(seq=seq, provider="pi", timestamp=STAMP, item=item)
        lines.append((json.dumps(row, separators=(",", ":")) + "\n").encode())
    return b"".join(lines)


def seed(home, work, count, rows, split):
    for directory in ("projects", "agents", "timelines"):
        (home / directory).mkdir()
    project = dict(projectId="restart", displayName="Restart", createdAt=STAMP, updatedAt=STAMP)
    (home / "projects/projects.json").write_text(json.dumps([
        dict(project, kind="directory", rootPath=str(work))]))
    (home / "projects/workspaces.json").write_text(json.dumps([
        dict(project, kind="local_checkout", cwd=str(work), workspaceId="restart-workspace")]))
    for index in range(count):
        stamp = f"2026-12-01T00:00:{10 - index:02d}.000Z"
        record = dict(id=agent(index), provider="pi", title=f"History {index}", cwd=str(work),
                      workspaceId="restart-workspace", createdAt=stamp, updatedAt=stamp,
                      lastStatus="idle", resumeOnStartup=False)
        (home / "agents" / f"{agent(index)}.json").write_text(json.dumps(record))
        (home / "timelines" / f"{agent(index)}.jsonl").write_bytes(history(index, rows, split))


def verify_disk(home, count, rows, split):
    digest = sha256()
    for index in range(count):
        data = (home / "timelines" / f"{agent(index)}.jsonl").read_bytes()
        check(data == history(index, rows, split), "history changed on disk")
        digest.update(data)
    return digest.hexdigest()


def listing(actual, count, *, status="idle"):
    check(isinstance(actual, list) and len(actual) == count, "list length")
    for index, record in enumerate(actual):
        want = dict(id=agent(index), name=f"History {index}", status=status, provider="pi",
                    workspaceId="restart-workspace", cwd="~/work")
        for key, value in want.items():
            check(record.get(key) == value, f"list {key} at {index}")
    return [row["id"] for row in actual]


def tail(actual, index, rows):
    check(actual.get("agentId") == agent(index), "logs identity")
    items = actual.get("items")
    check(items == [message(index, seq) for seq in range(max(1, rows - WIDTH + 1), rows + 1)],
          "logs ordered suffix")
    return [item["messageId"] for item in items]


def check_page_metadata(result, index, rows, projection, cursor, start, end, *, stale=False):
    epoch = result.get("epoch")
    check(isinstance(epoch, str) and epoch, "missing epoch")
    if cursor is not None:
        check((epoch != cursor["epoch"]) == stale, "epoch mismatch")
    direction = "before" if cursor is not None else "tail"
    check(result.get("agentId") == agent(index) and result.get("projection") == projection
          and result.get("direction") == direction and result.get("error") is None, "page identity")
    check(result.get("reset") is stale and result.get("staleCursor") is stale and result.get("gap") is False,
          "cursor reset flags")
    check(result.get("hasOlder") is (start > 1) and result.get("hasNewer") is (end < rows), "paging flags")
    # Empty objects and strings also have length zero. JSON booleans compare equal to 0 and 1.
    check(isinstance(result.get("entries"), list), "entries must be an array")
    window = result.get("window")
    check(window == dict(minSeq=int(rows > 0), maxSeq=rows, nextSeq=rows + 1)
          and all(type(seq) is int for seq in window.values()), "window")
    for key, anchor in (("startCursor", start), ("endCursor", end)):
        value = result.get(key)
        if start <= end:
            check(isinstance(value, dict) and type(value.get("seq")) is int
                  and value == dict(epoch=epoch, seq=anchor), key)
        else:
            check(key in result and value is None, key)


async def page(session, index, rows, projection, cursor=None, *, stale=False):
    direction = "before" if cursor else "tail"
    request = dict(type="fetch_agent_timeline_request", agentId=agent(index), projection=projection,
                   direction=direction, limit=WIDTH)
    if cursor:
        request["cursor"] = cursor
    result = await session.request(request, timeout=10)
    end = rows if not cursor or stale else cursor["seq"] - 1
    start = max(1, end - WIDTH + 1)
    check_page_metadata(result, index, rows, projection, cursor, start, end, stale=stale)
    entries = result["entries"]
    check(len(entries) == end - start + 1, "page length")
    for seq, entry in enumerate(entries, start):
        check(type(entry["seqStart"]) is int and type(entry["seqEnd"]) is int
              and entry["seqStart"] == entry["seqEnd"] == seq, "non-contiguous seq")
        check(entry["item"] == message(index, seq), "page body or order")
    return (result["startCursor"], result["endCursor"]), [entry["item"] for entry in entries]


def check_split(result, cursor):
    # These two projected items span four physical sequence numbers.
    check_page_metadata(result, 0, 10000, "projected", cursor, 4997, 5000)
    check(len(result["entries"]) == 2, "streaming page")
    for start, entry in zip((4997, 4999), result["entries"], strict=True):
        expected = message(0, start)
        expected["text"] += message(0, start + 1)["text"]
        check(type(entry["seqStart"]) is int and type(entry["seqEnd"]) is int
              and (entry["seqStart"], entry["seqEnd"]) == (start, start + 1)
              and entry["item"] == expected, "streaming pair did not merge")
    return [result[key]["seq"] for key in ("startCursor", "endCursor")]


async def split_page(session, tail_cursor):
    cursor = dict(epoch=tail_cursor["epoch"], seq=5001)
    result = await session.request(dict(type="fetch_agent_timeline_request", agentId=agent(0),
                                        projection="projected", direction="before", limit=2,
                                        cursor=cursor))
    return result, cursor


async def pages(session, count, rows, old, projection):
    """The epoch is process-local. A stale before must reset, then genuinely page back."""
    saved, anchors, split = [], [], None
    for index in range(count):
        first, _ = await page(session, index, rows, projection)
        saved.append(first[0])
        if rows:
            if old is not None:
                reset, _ = await page(session, index, rows, projection, old[index], stale=True)
                check(reset == first, "old cursor did not reset to current tail")
            if rows == 10000 and projection == "projected":
                result, cursor = await split_page(session, first[0])
                split = check_split(result, cursor)
            previous, _ = await page(session, index, rows, projection, first[0])
            check(previous[1]["seq"] + 1 == first[0]["seq"], "page boundary")
            anchors.append([cursor["seq"] for cursor in (*previous, *first)])
        else:
            anchors.append([])
        again, _ = await page(session, index, rows, projection)
        check(again == first, "tail changed after paging")
    return saved, anchors, split
