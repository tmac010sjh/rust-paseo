#!/usr/bin/env python3
"""Verify the checked-in manual and two independent real --help generations."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from generate import (COVERAGE, MANUAL, check, filename, generate, pinned_cli,
                      read_manual, write_manual)


def round_trip(binary, destination):
    files, tree = generate(binary)
    write_manual(destination, files)
    saved = read_manual(destination)
    if saved != files:
        raise ValueError("manual changed during write")
    return saved, tree


def verify_content(files, tree):
    # Independently check navigation and representative fields that could be
    # dropped by a renderer even if both runs produced identical output.
    for command, node in tree["commands"].items():
        text = files[filename(command)].decode("utf-8")
        parent = command.rpartition(" ")[0]
        required = ["Usage: " + node["usage"]]
        if parent:
            required.extend([f"]({filename(parent)})", "继承自 [`rust-paseo`](rust-paseo.md)"])
        required.extend(f"]({filename(command + ' ' + child)})"
                        for child in node["commands"] if child != "help")
        required.extend(["`-o, --format <FORMAT>` | `table` | `table`, `json`, `yaml`",
                         "`--home <HOME>` | `~/.paseo`"])
        if command == "rust-paseo agent send":
            required.extend(["`<ID>`（必填）", "`[PROMPT_ARGUMENT]`（可选）",
                             "`--behavior <BEHAVIOR>` | — | `queue`, `steer`, `interrupt`"])
        if command == "rust-paseo onboard":
            required.append("`--voice <VOICE>` | `ask` | `ask`, `enable`, `disable`")
        for fragment in required:
            if fragment not in text:
                raise ValueError(f"{command}: missing {fragment}")


def negative_cases(directory, files, tree):
    """Corrupt only disposable output and a copy of the completion manifest."""
    def reject(*markers, coverage=COVERAGE):
        try:
            check(directory, files, tree, coverage)
        except ValueError as error:
            if all(marker in str(error) for marker in markers):
                return
            raise ValueError(f"expected diagnostics {markers}, got {error}") from error
        raise ValueError(f"failed to reject drift: {markers}")

    leaf = directory / "rust-paseo.agent.send.md"
    leaf.unlink()
    reject(f"missing page: {leaf.name}", f"dead link: index.md -> {leaf.name}",
           f"dead link: rust-paseo.agent.md -> {leaf.name}")
    leaf.write_bytes(files[leaf.name])

    index = directory / "index.md"
    index.write_bytes(files[index.name].replace(leaf.name.encode(), b"absent.md"))
    reject("dead link: index.md -> absent.md", f"unindexed page: {leaf.name}")
    index.write_bytes(files[index.name])

    # Defaults are visible in help but not represented by completion metadata.
    onboard = directory / "rust-paseo.onboard.md"
    onboard.write_bytes(files[onboard.name].replace(b"`600`", b"`601`"))
    reject(f"page drift: {onboard.name}", "--timeout <TIMEOUT>", "`601`", "`600`")
    onboard.write_bytes(files[onboard.name])

    changed = json.loads(COVERAGE.read_text(encoding="utf-8"))
    changed["global_options"]["--format"]["short"] = "-x"
    send = changed["commands"]["rust-paseo agent send"]
    send["options"]["--behavior"]["choices"].remove("steer")
    send["arguments"][0]["optional"] = True
    del changed["commands"]["rust-paseo onboard"]
    copy = directory.parent / "changed-coverage.json"
    copy.write_text(json.dumps(changed), encoding="utf-8")
    reject("global_options/--format/short", "rust-paseo agent send/options/--behavior/choices",
           "rust-paseo agent send/arguments", "missing from completions: completions/commands/rust-paseo onboard",
           coverage=copy)


def verify(source):
    with tempfile.TemporaryDirectory(prefix="paseo-manual-check-") as tmp:
        first = Path(tmp) / "first"
        second = Path(tmp) / "second"
        with pinned_cli(source, parent=Path(tmp)) as cli:
            print(f"Pinned CLI sha256={cli.sha256}", flush=True)
            files, tree = round_trip(cli.path, first)
            repeated, second_tree = round_trip(cli.path, second)
        if files != repeated or tree != second_tree:
            raise ValueError("two independent help generations differ")
        print(f"PASS: two isolated --help traversals, {len(files)} identical files, "
              f"{sum(map(len, files.values()))} bytes", flush=True)
        check(first, files, tree)
        check(MANUAL, files, tree)
        verify_content(files, tree)
        print(f"PASS: {len(tree['commands'])} command pages + index, links, parameters, "
              f"defaults and {len(tree['global_options'])} global options match")
        negative_cases(second, files, tree)
        print("PASS: removed page, broken link, changed default and completion drift rejected")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    try:
        verify(parser.parse_args().cli)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"manual verification: {error}")
