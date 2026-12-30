#!/usr/bin/env python3
"""Generate or check the offline rust-paseo manual from a pinned CLI's help."""

import argparse
from dataclasses import dataclass
import difflib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
MANUAL = HERE / "manual"
COVERAGE = HERE.parent / "completions" / "coverage.json"
sys.path.insert(0, str(HERE.parent))
from artifact_pin.pin import pinned_cli
from completions.generate import NAME, OPTION, parse_help, rows


@dataclass
class Page:
    summary: str
    spec: dict
    children: dict[str, str]
    arguments: list
    options: dict[str, list]


def parse_page(command, text):
    # Reuse the completion parser's validated grammar (including safe command
    # words), but also retain the labels, descriptions and defaults it omits.
    spec = parse_help(command, text)
    summary, _, body = text.partition("Usage: " + spec["usage"])
    parts = re.split(r"^(Commands|Arguments|Options):\n", body, flags=re.M)
    sections = {name: rows(content) for name, content in zip(parts[1::2], parts[2::2])}
    options = {OPTION.fullmatch(row[0])[2]: row for row in sections["Options"]}
    return Page(summary.strip(), spec, dict(sections.get("Commands", [])),
                sections.get("Arguments", []), options)


def collect(binary):
    """Follow only subcommands advertised by this binary, never by coverage.json."""
    pages = {}
    pending = [NAME]
    with tempfile.TemporaryDirectory(prefix="paseo-manual-home-") as home:
        data = str(Path(home) / "data")
        env = {"HOME": home, "PASEO_HOME": data, "TMPDIR": home, "LC_ALL": "C", "NO_COLOR": "1",
               "RUST_PASEO_HELP_STYLE": "clap"}
        for command in pending:
            result = subprocess.run(
                [binary, "--home", data, *command.split()[1:], "--help"], cwd=home, env=env,
                stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8", timeout=10,
            )
            if result.returncode or result.stderr or home in result.stdout:
                raise RuntimeError(f"unexpected {command} --help output (exit {result.returncode})")
            page = pages[command] = parse_page(command, result.stdout)
            # Clap's synthetic `help` consumes topic names, not --help.
            pending.extend(f"{command} {child}" for child in page.spec["commands"] if child != "help")
        if any(Path(home).iterdir()):
            raise RuntimeError("--help wrote to temporary HOME")
    return pages


def completion_tree(pages):
    root = pages[NAME]
    commands = {}
    for command, page in pages.items():
        local = page.spec["options"].copy()
        for option, spec in root.spec["options"].items():
            if local.pop(option, None) != spec or page.options.get(option) != root.options[option]:
                raise ValueError(f"inherited option drift: {command} {option}: "
                                 f"{page.options.get(option)!r} != {root.options[option]!r}")
        commands[command] = dict(page.spec, options=local)
    return {"commands": commands, "global_options": root.spec["options"]}


def completion_errors(reference, live, path="completions"):
    """Keep command and option names in diagnostics even for a one-value change."""
    if isinstance(live, dict) and isinstance(reference, dict):
        for key in sorted(live.keys() | reference.keys()):
            field = f"{path}/{key}"
            if key not in live:
                yield f"missing from CLI: {field}"
            elif key not in reference:
                yield f"missing from completions: {field}"
            else:
                yield from completion_errors(reference[key], live[key], field)
    elif reference != live or type(reference) is not type(live):
        yield f"parameter drift: {path}: completions={reference!r}, CLI={live!r}"


def filename(command):
    # Dots cannot occur in a validated command word, unlike hyphens.
    return command.replace(" ", ".") + ".md"


def link(command):
    return f"[`{command}`]({filename(command)})"


def description(text):
    return " — " + text if text else ""


def option_table(options):
    yield "| 选项 | 默认值 | 可选值 | 说明 |"
    yield "| --- | --- | --- | --- |"
    for name in sorted(options):
        label, detail = options[name]
        # --home uses free-form '(default: ...)' rather than Clap's brackets.
        default = re.search(r"\[default: ([^\]]+)\]|\(default: ([^)]+)\)", detail)
        value = choices = "—"
        if default:
            value = f"`{default[1] or default[2]}`"
            detail = detail.replace(default[0], "")
        possible = re.search(r"\[possible values: ([^\]]+)\]", detail)
        if possible:
            choices = ", ".join(f"`{item.strip()}`" for item in possible[1].split(","))
            detail = detail.replace(possible[0], "")
        note = detail.strip().replace("|", r"\|") or "—"
        yield f"| `{label}` | {value} | {choices} | {note} |"


def render_page(command, page, root):
    parent = command.rpartition(" ")[0]
    nav = "[命令索引](index.md)"
    if parent:
        nav += " · 上级：" + link(parent)
    lines = [f"# `{command}`", "", nav, ""]
    if page.summary:
        lines.extend([page.summary, ""])
    lines.extend(["```text", "Usage: " + page.spec["usage"], "```", ""])
    if page.children:
        lines.extend(["## 子命令", ""])
        for child, summary in sorted(page.children.items()):
            item = "`help`" if child == "help" else link(f"{command} {child}")
            lines.append(f"- {item}{description(summary)}")
        lines.append("")
    if page.arguments:
        lines.extend(["## 位置参数", ""])
        for label, detail in page.arguments:
            required = "必填" if label.startswith("<") else "可选"
            lines.append(f"- `{label}`（{required}）{description(detail)}")
        lines.append("")
    local = {name: row for name, row in page.options.items() if name not in root.options}
    if local:
        lines.extend(["## 本命令选项", "", *option_table(local), ""])
    source = "（继承自 " + link(NAME) + "）" if parent else ""
    lines.extend([f"## 全局选项{source}", "", *option_table(root.options), ""])
    return "\n".join(lines)


def render(pages):
    index = ["# rust-paseo 离线命令索引", "",
             "`<参数>` 为必填，`[参数]` 为可选，互斥或组合要求以各页 Usage 为准。",
             "表中 `—` 表示帮助未列出该项。各页均列出全局选项；`help` 是所在命令的帮助入口。", ""]
    files = {}
    for command, page in sorted(pages.items()):
        indent = "  " * command.count(" ")
        index.append(f"{indent}- {link(command)}{description(page.summary)}")
        files[filename(command)] = render_page(command, page, pages[NAME]).encode("utf-8")
    files["index.md"] = ("\n".join(index) + "\n").encode("utf-8")
    return files


def generate(binary):
    pages = collect(binary)
    tree = completion_tree(pages)
    return render(pages), tree


def write_manual(directory, files):
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        raise ValueError(f"output directory must be empty: {directory}")
    for name, content in files.items():
        with (directory / name).open("xb") as output:
            output.write(content)


def read_manual(directory):
    files = {}
    for file in sorted(directory.iterdir()):
        if file.is_symlink() or not file.is_file():
            raise ValueError(f"not a regular manual page: {file}")
        files[file.name] = file.read_bytes()
    return files


def manual_errors(expected, actual):
    for name in sorted(expected.keys() - actual.keys()):
        yield f"missing page: {name}"
    for name in sorted(actual.keys() - expected.keys()):
        yield f"extra page: {name}"
    for name, data in sorted(actual.items()):
        text = data.decode("utf-8")
        if name in expected and data != expected[name]:
            diff = difflib.unified_diff(text.splitlines(True), expected[name].decode().splitlines(True),
                                        fromfile=name, tofile=f"CLI/{name}", n=1)
            yield f"page drift: {name}\n{''.join(diff)}"
        # Only sibling links are emitted. Check the files on disk, not the CLI tree.
        targets = set(re.findall(r"\[[^\]\n]*\]\(([^)\n]*)\)", text))
        for target in sorted(targets - actual.keys()):
            yield f"dead link: {name} -> {target}"
        if name == "index.md":
            for target in sorted(actual.keys() - targets - {name}):
                yield f"unindexed page: {target}"
        elif "index.md" not in targets:
            yield f"missing index link: {name}"


def check(directory, files, tree, coverage=COVERAGE):
    reference = json.loads(coverage.read_text(encoding="utf-8"))
    errors = list(completion_errors(reference, tree))
    errors.extend(manual_errors(files, read_manual(directory)))
    if errors:
        raise ValueError("\n".join(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--output", type=Path, help="generate into a new or empty directory")
    mode.add_argument("--check", nargs="?", type=Path, const=MANUAL, default=MANUAL,
                      help="check a directory without writing (default: checked-in manual)")
    args = parser.parse_args()
    with pinned_cli(args.cli) as cli:
        files, tree = generate(cli.path)
    if args.output:
        write_manual(args.output, files)
    check(args.output or args.check, files, tree)
    print(f"PASS: {len(tree['commands'])} commands + index, links and completions match")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"manual: {error}")
