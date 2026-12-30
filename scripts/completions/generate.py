#!/usr/bin/env python3
"""Generate offline completions from the public rust-paseo Clap help tree."""

import argparse
import json
import re
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "rust-paseo"
# Help describes the argument shape but doesn't distinguish strings and paths.
PATHS = {"HOME": "dir", "CWD": "dir", "PATH": "dir", "IMAGE": "file",
         "PROMPT_FILE": "file", "OUTPUT_SCHEMA": "file"}
# Only this small alphabet can enter generated Shell source or a help argv.
WORD = r"[a-zA-Z0-9][a-zA-Z0-9_-]*"
OPTION = re.compile(rf"(?:(-[a-zA-Z0-9]), )?(--{WORD})(?: <([A-Z0-9_]+)>)?")


def rows(section):
    """Split Clap's first column from descriptions, including wrapped lines."""
    result = []
    for line in section.splitlines():
        if not line.strip():
            continue
        if not line.startswith("  "):
            raise ValueError(f"unexpected help line: {line!r}")
        if line.startswith("        ") and result:
            result[-1][1] += " " + line.strip()
        else:
            label, _, description = line.strip().partition("  ")
            result.append([label, description.strip()])
    return result


def value_spec(name, description):
    spec = {"value": name, "kind": PATHS.get(name, "value")}
    if "[possible values:" in description:
        values = re.search(r"\[possible values: ([^\]]+)\]", description)
        choices = [x.strip() for x in values[1].split(",")] if values else []
        if not choices or not all(re.fullmatch(WORD, x) for x in choices):
            raise ValueError(f"unsupported enum for {name}: {description}")
        spec.update(kind="enum", choices=choices)
    return spec


def parse_help(command, text):
    usage = re.search(r"^Usage: (.+)$", text, re.M)
    if not usage or not (usage[1] + " ").startswith(command + " "):
        raise ValueError(f"missing or unexpected usage for {command}")
    parts = re.split(r"^(\S[^\n]*):\n", text[usage.end():], flags=re.M)
    sections = dict(zip(parts[1::2], parts[2::2]))
    if (parts[0].strip() or len(sections) != len(parts[1::2])
            or set(sections) - {"Commands", "Arguments", "Options"} or "Options" not in sections):
        raise ValueError(f"unexpected help sections for {command}: {list(sections)}")

    children = []
    for child, _ in rows(sections.get("Commands", "")):
        if not re.fullmatch(WORD, child) or child in children:
            raise ValueError(f"unexpected command: {child!r}")
        children.append(child)
    if bool(children) != ("<COMMAND>" in usage[1]):
        raise ValueError(f"incomplete command list for {command}")

    arguments = []
    for label, description in rows(sections.get("Arguments", "")):
        variadic = label.endswith("...")
        label = label.removesuffix("...")
        if not re.fullmatch(r"<[A-Z0-9_]+>|\[[A-Z0-9_]+\]", label):
            raise ValueError(f"unexpected argument: {label!r}")
        arguments.append(dict(value_spec(label[1:-1], description), optional=label[0] == "["))

        if variadic:
            arguments[-1]["variadic"] = True

    options = {}
    for label, description in rows(sections["Options"]):
        match = OPTION.fullmatch(label)
        if not match or match[2] in options:
            raise ValueError(f"unexpected option for {command}: {label!r}")
        short, long, value = match.groups()
        spec = value_spec(value, description) if value else {"kind": "flag"}
        if short:
            spec["short"] = short
        options[long] = spec
    if "--help" not in options:
        raise ValueError(f"incomplete options for {command}")
    return {"usage": usage[1], "commands": sorted(children), "arguments": arguments, "options": options}


def discover(binary):
    """Every subprocess is a --help invocation, never a business command."""
    binary = binary.resolve(strict=True)
    before = binary.stat()
    pending = [NAME]
    commands = {}
    globals_ = {}
    with tempfile.TemporaryDirectory(prefix="paseo-help-") as home:
        data = str(Path(home) / "data")
        env = {"HOME": home, "PASEO_HOME": data, "LC_ALL": "C", "NO_COLOR": "1",
               "RUST_PASEO_HELP_STYLE": "clap"}
        for command in pending:
            path = command.split()[1:]
            # Clap takes the display name from argv[0], even for a renamed copy.
            result = subprocess.run(
                [NAME, "--home", data, *path, "--help"], executable=binary, env=env, cwd=home,
                stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10,
            )
            if result.returncode or result.stderr:
                raise RuntimeError(f"{command} --help failed: {result.stderr}")
            node = parse_help(command, result.stdout)
            if not path:
                globals_ = node["options"].copy()
            for option, spec in globals_.items():
                if node["options"].pop(option, None) != spec:
                    raise ValueError(f"global option mismatch: {command} {option}")
            commands[command] = node
            # Clap's synthetic `help` consumes command names, not --help.
            pending.extend(f"{command} {child}" for child in node["commands"] if child != "help")
        if any(Path(home).iterdir()):
            raise RuntimeError("help collection unexpectedly wrote to its isolated HOME")
    # A concurrent Cargo job may have replaced the shared debug executable.
    after = binary.stat()
    if before.st_ino != after.st_ino or before.st_mtime_ns != after.st_mtime_ns:
        raise RuntimeError("CLI changed during help collection; retry from a stable build")
    return {"global_options": globals_, "commands": commands}


def manifest(tree):
    return json.dumps(tree, indent=2, sort_keys=True) + "\n"


def option_words(options):
    words = []
    for name, spec in sorted(options.items()):
        tag = ",".join([spec["kind"], *spec.get("choices", [])])
        words.append(f"{name}:{tag}")
        if "short" in spec:
            words.append(f"{spec['short']}:{tag}")
    return " ".join(words)


def table(tree, fish=False):
    # Share cases for identical grammars (e.g. `run` and `agent run`).
    groups = {}
    for command, node in sorted(tree["commands"].items()):
        key = (" ".join(node["commands"]), option_words(node["options"]),
               tuple(arg["kind"] for arg in node["arguments"]))
        groups.setdefault(key, []).append(command.replace(" ", ":"))
    lines = []
    for (children, options, args), names in groups.items():
        if not (children or options or args):
            continue
        if fish:
            lines.append(f"            case {' '.join(names)}")
            if children:
                lines.append(f"                set children {children}")
            if options:
                lines.append(f"                set -a specs {options}")
            if args:
                lines.append(f"                set positional {' '.join(args)}")
        else:
            lines.append(f"        {'|'.join(names)})")
            if children:
                lines.append(f"            children=({children})")
            if options:
                lines.append(f"            specs+=({options})")
            if args:
                lines.append(f"            positional='{':'.join(args)}:'")
            lines.append("            ;;")
    return "\n".join(lines)


def render(tree):
    def template(name):
        return (HERE / "templates" / (name + ".in")).read_text(encoding="utf-8")

    def populate(name, fish=False):
        return (template(name).replace("@GLOBALS@", option_words(tree["global_options"]))
                .replace("@TABLE@", table(tree, fish)))

    common = populate("common.sh")
    return {
        "coverage.json": manifest(tree),
        "rust-paseo.bash": template("bash").replace("@COMMON@", common),
        "_rust-paseo": template("zsh").replace("@COMMON@", common),
        "rust-paseo.fish": populate("fish", fish=True),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="trusted debug rust-paseo executable")
    parser.add_argument("--output", type=Path, default=HERE)
    args = parser.parse_args()
    tree = discover(args.binary)
    args.output.mkdir(exist_ok=True, parents=True)
    for name, text in render(tree).items():
        (args.output / name).write_bytes(text.encode())
    print(f"Read {len(tree['commands'])} help pages; wrote coverage and three completions to {args.output}")


if __name__ == "__main__":
    main()
