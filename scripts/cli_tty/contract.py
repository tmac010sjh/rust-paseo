"""Independent offline inputs and output checks for the CLI terminal matrix."""

import json
import re
import time


LONG = "并行校验  " + "segment-0123456789/" * 6 + "Cafe\u0301 分支 "
# Newest first. Seven-character IDs share six characters, and the long names
# differ only at the very end. Sorting or comparing just a prefix is not enough.
SAMPLES = (
    ("cab025d0-0000-4000-8000-000000000001", "pi", "中文 任务一"),
    ("cab025a0-0000-4000-8000-000000000002", "claude", LONG + "甲"),
    ("cab025c0-0000-4000-8000-000000000003", "codex", "Cafe\u0301  A\u030a la carte"),
    ("cab025b0-0000-4000-8000-000000000004", "pi", LONG + "乙"),
)
MISSING = "ffffffff-ffff-4fff-8fff-ffffffffffff"
COLUMNS = ("shortId", "name", "provider", "thinking", "status", "cwd", "created")
CONTROLS = re.compile(r"[\x00-\x09\x0b-\x1f\x7f-\x9f]")
SGR = re.compile(r"\x1b\[[0-9;:]*m")


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def seed(home, work):
    """Populate the directory registries required by ls, before daemon startup."""
    now = time.time()

    def stamp(days):
        # Keep the relative CREATED cell half a day away from a rollover.
        return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(now - (days + 0.5) * 86400))

    def write(path, value):
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")

    base = dict(projectId="tty-project", displayName="CLI", createdAt=stamp(8), updatedAt=stamp(1))
    write(home / "projects/projects.json", [dict(base, kind="directory", rootPath=str(work))])
    write(home / "projects/workspaces.json", [dict(base, kind="local_checkout", cwd=str(work),
                                                  workspaceId="tty-workspace")])
    expected = []
    for days, (agent, provider, title) in enumerate(SAMPLES, 2):
        labels = {"sample": agent[:7]}
        record = dict(id=agent, provider=provider, title=title, labels=labels, cwd=str(work),
                      workspaceId="tty-workspace", createdAt=stamp(days), updatedAt=stamp(days),
                      lastStatus="idle", resumeOnStartup=False)
        write(home / "agents" / f"{agent}.json", record)
        expected.append(dict(id=agent, shortId=agent[:7], name=title, provider=provider,
                             thinking="auto", status="idle", cwd="~/work", created=f"{days} days ago",
                             background=False, labels=labels, workspaceId="tty-workspace"))
    return expected


def unique_object(pairs):
    obj = dict(pairs)
    check(len(obj) == len(pairs), "duplicate JSON field")
    return obj


def check_table(text, expected):
    lines = text.split("\n")
    check(len(lines) == len(expected) + 2 and lines[-1] == "", "wrong table row count or terminator")
    headers = ("ID", "NAME", "PROVIDER", "THINKING", "STATUS", "CWD", "CREATED")
    rows = [headers, *(tuple(row[key] for key in COLUMNS) for row in expected)]
    for index, cells in enumerate(rows):
        # Padding may vary, but spaces within a name and every cell on this line matter.
        pattern = " {2,}".join(map(re.escape, cells))
        check(re.fullmatch(pattern, lines[index]), f"table line {index + 1}: expected row {cells[0]}")


def verify_output(result, expected, flags, *, tty, missing):
    code, stdout, stderr = result
    check(code == int(missing), f"expected exit {int(missing)}, got {code}")
    data, other = (stderr, stdout) if missing else (stdout, stderr)
    check(not other, "unexpected stdout" if missing else "unexpected stderr")
    text = data.decode("utf-8", errors="strict")
    if tty and not flags and not missing:
        text = SGR.sub("", text)  # Only the default interactive table may be decorated.
    check(not CONTROLS.search(text), "unexpected control character or terminal styling")

    error = {"code": "AGENT_NOT_FOUND", "message": f"Agent not found: {MISSING}",
             "details": 'Use "paseo ls" to list available agents'}
    if "--json" in flags:
        parsed = json.loads(data, object_pairs_hook=unique_object)
        if missing:
            check(parsed == {"error": error}, "unexpected JSON diagnostic")
        else:
            check(isinstance(parsed, list) and len(parsed) == len(expected), "wrong JSON list shape")
            for row, wanted in zip(parsed, expected, strict=True):
                check(row == wanted and row["background"] is False, f"wrong JSON row {wanted['shortId']}")
    elif missing:
        check(text == f"Error: {error['message']}\n{error['details']}\n", "unexpected diagnostic")
    elif "--quiet" in flags:
        check(text == "".join(row["id"] + "\n" for row in expected), "expected ordered full IDs only")
    else:
        check_table(text, expected)
