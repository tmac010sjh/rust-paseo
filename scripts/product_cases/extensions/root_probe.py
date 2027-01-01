"""RP-13L counterexample: compare advertised root names only, not command behavior."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

from scripts.artifact_pin.pin import pinned_cli
from scripts.completions.generate import NAME, WORD, parse_help, rows
from scripts.product_cases.extensions import aliases
from scripts.product_cases.extensions.reverse import differences

CASE_ID = "extensions.cli.root.help"


def root_help(*program):
    with tempfile.TemporaryDirectory(prefix="rp13l-root-") as tmp:
        home = Path(tmp) / "home"
        home.mkdir(mode=0o700)
        before = aliases.directory_stamp(home)
        env = dict(HOME=home, PASEO_HOME=home, XDG_CONFIG_HOME=home, TMPDIR=home,
                   NO_COLOR="1", CI="1", DO_NOT_TRACK="1", COLUMNS="90", LC_ALL="C")
        result = subprocess.run([*program, "--home", home, "--help"], cwd=home, env=env,
                                stdin=subprocess.DEVNULL, capture_output=True,
                                timeout=20)
        if result.returncode or result.stderr or not result.stdout:
            raise RuntimeError(f"unexpected root help output or exit (exit {result.returncode})")
        if not aliases.unchanged(home, before):
            raise RuntimeError("unexpected root help writes")
        return result.stdout.decode('utf-8')


def summary(output, parse):
    return dict(names=parse(output), stdout_sha256=hashlib.sha256(output.encode('utf-8')).hexdigest())


def check_root_headers(text, pattern):
    # rows() treats deeply indented lines as wrapped descriptions. Look for
    # extra headers before parsing rows, but require the originals verbatim.
    lines = text.splitlines()
    if [line for line in lines if re.match(r"\s*Commands\s*:", line)] != ["Commands:"]:
        raise ValueError("invalid root command list")
    # A group such as "paseo script" also has a nonempty Commands section.
    usages = [line for line in lines if re.match(r"\s*Usage\s*:", line)]
    if len(usages) != 1 or not re.fullmatch(pattern, usages[0]):
        raise ValueError("invalid root help usage")


def rust_commands(text):
    # The completion parser discards descriptions, where Clap prints visible aliases.
    if re.search(r"\[\s*alias(?:es)?\s*:", text):
        raise ValueError("unreviewed Clap alias")
    # The completion parser validates the syntax, but sorts names for shell output.
    # parse_help starts at Usage, while display order comes from the full text.
    check_root_headers(text, rf"Usage: {re.escape(NAME)}(?: \[OPTIONS\])? <COMMAND>")
    try:
        commands = parse_help(NAME, text)["commands"]
    except ValueError:
        raise ValueError("unexpected Rust root help") from None
    check_names(commands)
    section = text.partition("\nCommands:\n")[2]
    block = re.split(r"^\S", section, maxsplit=1, flags=re.M)[0]
    names = [label for label, _ in command_rows(block)]
    if sorted(names) != commands:
        raise ValueError("inconsistent Rust root command list")
    return names


def command_rows(block):
    # The completion parser includes the offending line in its diagnostics.
    try:
        return rows(block)
    except ValueError:
        raise ValueError("invalid root command list") from None


def node_commands(text):
    if not text.startswith("Usage: paseo "):
        raise ValueError("unexpected Node root help")
    check_root_headers(text, r"Usage: paseo(?: \[options\])? \[command\]")
    names = []
    for label, _ in command_rows(text.partition("\nCommands:\n")[2]):
        match = re.fullmatch(rf"({WORD})(?: (?:<{WORD}>|\[{WORD}\]))*", label)
        if not match:
            raise ValueError("unreviewed command or alias syntax")
        names.append(match[1])
    check_names(names)
    return names


def check_names(names):
    if (not isinstance(names, list) or not names
            or any(not isinstance(name, str) or not re.fullmatch(WORD, name) for name in names)
            or len(set(names)) != len(names)):
        raise ValueError("invalid root command list")


def compare(node_names, rust_names):
    check_names(node_names)
    check_names(rust_names)
    return differences((("command", name, True) for name in node_names),
                       (("command", name, True) for name in rust_names))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rust_cli", type=Path)
    parser.add_argument("node_cli_021", type=Path)
    parser.add_argument("node_cli_018", type=Path)
    args = parser.parse_args()
    node = shutil.which("node")
    if not node:
        parser.error("node is required")
    pending = False
    with pinned_cli(args.rust_cli) as cli:
        # No historical coreCommands or Node inventory in the Rust discovery path.
        rust_names = rust_commands(root_help(cli.path))
        for version, root in [("0.21.0", args.node_cli_021), ("0.18.2", args.node_cli_018)]:
            package = json.loads((root / "package.json").read_text())
            if package["name"] != "@getpaseo/cli" or package["version"] != version:
                raise ValueError(f"expected @getpaseo/cli {version}")
            node_names = node_commands(root_help(node, root.resolve() / "dist/index.js"))
            gaps = compare(node_names, rust_names)
            pending |= bool(gaps)
            print(json.dumps(dict(case_id=CASE_ID, node_version=version, rust_sha256=cli.sha256,
                                  node_count=len(node_names), rust_count=len(rust_names),
                                  unresolved=[gap._asdict() for gap in gaps])))
    return int(pending)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        # A broken probe is not the expected product counterexample.
        print(f"{CASE_ID}: incomplete evidence ({type(exc).__name__})", file=sys.stderr)
        raise SystemExit(2) from None
