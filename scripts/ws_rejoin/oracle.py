"""RP-7B: compare WS and canonical history with the independent JSONL log."""
import hashlib
import json
from pathlib import Path
from typing import NamedTuple


MAX_ROWS = 2048
PAGE_SIZE = 32


class CheckError(RuntimeError):
    """Only fixed, report-safe check names, never frames or credentials."""


def require(condition, code):
    if not condition:
        raise CheckError(code)


class Row(NamedTuple):
    seq: int
    digest: bytes


def row(seq, event):
    require(type(seq) is int and seq > 0 and event.get("provider") == "pi"
            and isinstance(event.get("item"), dict), "invalid_row")
    # Preserve identity and content without keeping copies of the entire payload.
    data = json.dumps([event.get("turnId"), event["item"]], sort_keys=True).encode()
    return Row(seq, hashlib.sha256(data).digest())


def persisted(path: Path, payload_bytes: int) -> list[Row]:
    expected = []
    with path.open() as timeline:
        for seq, line in enumerate(timeline, 1):
            entry = json.loads(line)
            require(seq <= MAX_ROWS and entry["seq"] == seq, "invalid_durable_sequence")
            item = entry["item"]
            if seq == 1:
                require(item["type"] == "user_message", "missing_prompt")
            else:
                require(item["type"] == "assistant_message" and json.loads(item["text"]) == {
                    "agent": 0, "seq": seq - 1, "payload": "x" * payload_bytes,
                }, "offline_stream_mismatch")
            expected.append(row(entry["seq"], entry))
    require(len(expected) > 1, "empty_durable_stream")
    return expected


def after_page(page, agent, cursor, limit):
    epoch = cursor["epoch"]
    require(page["agentId"] == agent and page["epoch"] == epoch
            and page["projection"] == "canonical" and page["direction"] == "after"
            and all(page[key] is False for key in ("reset", "staleCursor", "gap")),
            "invalid_page_context")
    entries = page["entries"]
    require(0 < len(entries) <= limit <= PAGE_SIZE, "invalid_page_size")
    rows = []
    for entry in entries:
        require(entry["seqStart"] == entry["seqEnd"], "noncanonical_entry")
        rows.append(row(entry["seqStart"], entry))
    require(page["startCursor"] == {"epoch": epoch, "seq": rows[0].seq}
            and page["endCursor"] == {"epoch": epoch, "seq": rows[-1].seq}
            and cursor["seq"] < rows[-1].seq <= cursor["seq"] + limit,
            "invalid_page_cursor")
    return rows


def differences(expected: list[Row], observed: list[Row]) -> dict[str, int]:
    reference = dict(expected)
    seen = {r.seq for r in observed}
    return {
        "missing": len(reference.keys() - seen),
        "duplicates": len(observed) - len(seen),
        "unexpected": len(seen - reference.keys()),
        "out_of_order": sum(a.seq > b.seq for a, b in zip(observed, observed[1:])),
        "content_mismatch": sum(r.seq in reference and reference[r.seq] != r.digest
                                for r in observed),
    }
