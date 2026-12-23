"""Label the input at construction time; never parse the viewer's output as truth."""

import json
from dataclasses import dataclass
from itertools import zip_longest

KEEP = 32
FRAME_BYTES = 256 * 1024
FILE_BYTES = 8 * 1024 * 1024
QUERY = "mIx"
LONG_QUERY = "界" * 64
BAD = (
    b'{"CANARY":', b'\xff', b'[{"id":"CANARY"}]',
    b'[]'.ljust(FRAME_BYTES + 1),  # otherwise valid, one byte too long
    b'X' * (FRAME_BYTES + 1) + b'[]',  # must not parse the tail as another frame
)
LONG_COUNT = 4096 - len(BAD)


def compare(expected, actual):
    for line, (want, got) in enumerate(zip_longest(expected, actual), 1):
        if want != got:
            raise AssertionError(f"line {line}: expected {want!r}, got {got!r}")


@dataclass
class Frame:
    rows: list[str]
    kind: str = "sessions"
    truncated: int = 0

    def view(self, query):
        if self.kind != "sessions":
            return self.kind, self.rows
        matches = [row for row in self.rows if query.lower() in row.lower()]
        title = f"sessions {len(matches)}/{len(self.rows)}"
        if self.truncated:
            title += f" truncated={self.truncated}"
        return title, matches or ["(empty)"]


@dataclass
class Window:
    frames: list[Frame]
    bad: int
    dropped: int

    @property
    def totals(self):
        return f"bad={self.bad} dropped={self.dropped}"

    def view(self, index, query):
        title, rows = self.frames[index].view(query)
        return f"{index + 1}/{len(self.frames)} {title}", rows

    def plain(self, query):
        yield f"Paseo frames={len(self.frames)} {self.totals}"
        for index in range(len(self.frames)):
            title, rows = self.view(index, query)
            yield title
            yield from rows


def snapshot(number, age, sample):
    if age == 5:
        return b"[]", Frame([])
    if age == 4:
        return sample[1], Frame(["localDaemon stopped", "connectedDaemon not_probed"], "status")
    if age == 3:
        return sample[3], Frame(["home ok", "daemon skipped", "relay skipped"], "doctor ok")

    # The two ends both have multiple pages. Other frames include short lists,
    # exactly one page of hits, no visible hits, and a 257th (discarded) hit.
    size = {0: 15, 2: 257, 6: 7, 7: 3}.get(age, 13 if age < KEEP else 1)
    sessions, rows = [], []
    for i in range(1, size + 1):
        short = f"{number:04}{i:03}"
        name = f"Mix-{i}" if i % 2 and age != 1 else f"任务-{i}"
        if age == 0 and i == 2:
            name = LONG_QUERY
        # Searching full IDs instead of the seven displayed characters would
        # wrongly match every row, including all of the penultimate frame.
        sessions.append(dict(id=short + "-mix", name=name, provider="pi", status="idle"))
        if i <= 256:
            rows.append(f"idle {short} {name} pi")
    data = json.dumps(sessions, ensure_ascii=False, separators=(",", ":")).encode()
    if age == 2:
        data = data.ljust(FRAME_BYTES)  # exact-cap valid line after an overlong one
    return data, Frame(rows, truncated=size - len(rows))


def replay(count, sample):
    before = dict(zip((2, 3, count - 5, count - 2, count), BAD, strict=True))
    chunks, valid = [], []
    for number in range(1, count + 1):
        data, frame = snapshot(number, count - number, sample)
        valid.append(frame)
        if number in before:
            data = before[number] + b"\n" + data
        if number == 4:
            data = b"\n \t\r\n" + data  # neither bad nor valid
        chunks.append(data)

    if count == LONG_COUNT:
        # Pad only older valid JSON records, not the malformed lines or the
        # exact-cap record. Include separators in the budget, but no final LF.
        spare = FILE_BYTES - sum(map(len, chunks)) - (len(chunks) - 1)
        pad, extra = divmod(spare, count - KEEP)
        assert 0 <= pad < 4096
        for i in range(count - KEEP):
            chunks[i] += b" " * (pad + (i < extra))
    payload = b"\n".join(chunks)
    assert count != LONG_COUNT or len(payload) == FILE_BYTES
    retained = valid[-KEEP:]
    return payload, Window(retained, len(before), len(valid) - len(retained))
