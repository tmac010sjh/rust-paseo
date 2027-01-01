#!/usr/bin/env python3
"""Build and compare the v0.21 Paseo API/CLI/WS parity matrix.

The matrix deliberately uses only the Python standard library.  It is an
*evidence collector*, not an implementation claim: protocol schemas are
collected from the read-only upstream distribution, while Rust coverage is
collected from source and (optionally) isolated CLI help output.  Every report
entry keeps its source and confidence so a static hit cannot be mistaken for a
live behavior proof.
"""

from __future__ import annotations

import argparse
from bisect import bisect_right
import base64
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
from collections import Counter, defaultdict
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence
from urllib.parse import urlparse

if __package__:
    from . import script_behavior as scripts, terminal_behavior as terminals, usage_behavior as usage
    from . import agent_missing as missing, host_behavior as hosts
    from . import directory_behavior as directory, project_behavior as project, timeline_behavior as timeline
    from . import label_behavior as labels, upstream_errors, workspace_relations as workspace
else:
    import agent_missing as missing
    import directory_behavior as directory
    import host_behavior as hosts
    import label_behavior as labels
    import project_behavior as project
    import script_behavior as scripts
    import terminal_behavior as terminals
    import timeline_behavior as timeline
    import upstream_errors
    import usage_behavior as usage
    import workspace_relations as workspace

SCHEMA_VERSION = 1
EXTRACTOR_VERSION = "rp-5l-parity-matrix/8"
DEFAULT_UPSTREAM = Path(
    "/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo"
)
PACKAGES = ("cli", "client", "protocol", "relay", "server")
UPSTREAM_VERSION = "0.21.0"
PRODUCTION_PORT = 6767
_SEEDED_SUITES = {"restart_before": "project", "seed_file": "project-edit", "timeline_seed": "timeline",
                  "client_capabilities": directory.CAPABLE, "directory_seed": "directory",
                  "workspace_seed": workspace.SUITE, "label_seed": labels.SUITE, "script_seed": scripts.SUITE,
                  "agent_missing_vector": missing.SUITE, "host_vector": hosts.SUITE, "usage_vector": usage.SUITE,
                  **{marker: suite for suite, marker in terminals.MARKERS.items()}}

# These are intentionally conservative.  The matrix must not hide an endpoint
# merely because a caller used a convenient but unsafe URL.
_LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
_VOLATILE_KEYS = {
    "serverReceivedAt",
    "serverSentAt",
    "startedAt",
    "updatedAt",
    "createdAt",
    "archivedAt",
    "timestamp",
    "enqueuedAt",
    "pid",
    "serverId",
    "sourceId",
}
_OOS_COMMANDS = {
    "speech",
    "plugin",
    "schedule",
    "heartbeat",
    "permit",
    "hub",
}
_OOS_SCHEMA_WORDS = ("speech", "browser", "plugin", "chat", "schedule", "loop")
_ERROR_MARKERS = (
    "ERROR",
    "FAILED",
    "INVALID",
    "NOT_FOUND",
    "NOT_RUNNING",
    "NOT_READY",
    "UNSUPPORTED",
    "TIMEOUT",
    "UNREACHABLE",
    "CONFLICT",
    "AUTH",
    "REQUIRED",
    "MISSING",
    "CANCEL",
    "DENIED",
    "FORBIDDEN",
    "EXHAUST",
    "LIMIT",
    "REPLACED",
    "AMBIGUOUS",
    "MISMATCH",
    "UPDATE",
    "CREATE",
    "DELETE",
    "ARCHIVE",
    "SEND",
    "INSPECT",
    "IMPORT",
    "STOP",
    "WAIT",
    "OUTPUT",
    "PROMPT",
    "TARGET",
    "PASSWORD",
    "PROVIDER",
    "WORKSPACE",
    "AGENT",
    "DAEMON",
    "RELAY",
    "LOCAL",
    "RESOURCE",
    "DIRECTORY",
)


class MatrixError(RuntimeError):
    """A fail-closed matrix input or safety error."""


def _json_dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def _read_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise MatrixError(f"non-UTF-8 source: {path}") from exc
    except OSError as exc:
        raise MatrixError(f"cannot read source: {path}: {exc}") from exc


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
    except OSError as exc:
        raise MatrixError(f"cannot hash source: {path}: {exc}") from exc
    return digest.hexdigest()


def _relative(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return path.name


def _source(path: Path, root: Path, line: int | None = None) -> dict[str, Any]:
    result: dict[str, Any] = {"path": _relative(path, root)}
    if line is not None:
        result["line"] = line
    return result


def _line_number(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def _camel_to_kebab(value: str) -> str:
    value = re.sub(r"([a-z0-9])([A-Z])", r"\1-\2", value)
    return value.replace("_", "-").lower()


def _camel_to_snake(value: str) -> str:
    value = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", value)
    return value.replace("-", "_").lower()


def _iter_regular_files(root: Path, suffixes: Sequence[str] = ()) -> Iterator[Path]:
    if not root.is_dir():
        return
    # Prune dependency trees before walking.  A Path.rglob followed by a
    # post-filter still traverses every nested node_modules dependency and can
    # turn a read-only inventory into a multi-minute scan.
    for directory, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = sorted(name for name in dirnames if name != "node_modules")
        for filename in sorted(filenames):
            path = Path(directory) / filename
            if suffixes and not any(filename.endswith(suffix) for suffix in suffixes):
                continue
            yield path


def _package_inventory(upstream: Path) -> dict[str, Any]:
    packages: dict[str, Any] = {}
    for package in PACKAGES:
        directory = upstream / package
        manifest = directory / "package.json"
        if not manifest.is_file():
            raise MatrixError(f"missing upstream package manifest: {package}")
        try:
            document = json.loads(_read_text(manifest))
        except json.JSONDecodeError as exc:
            raise MatrixError(f"invalid upstream package manifest: {manifest}") from exc
        if document.get("name") != f"@getpaseo/{package}":
            raise MatrixError(f"unexpected package name in {manifest}")
        if document.get("version") != UPSTREAM_VERSION:
            raise MatrixError(f"unexpected upstream version for {package}: expected {UPSTREAM_VERSION}")
        files: list[dict[str, str]] = []
        tree = hashlib.sha256()
        for path in _iter_regular_files(directory):
            if path.suffix == ".map":
                continue
            relative = _relative(path, upstream)
            digest = _sha256(path)
            files.append({"path": relative, "sha256": digest})
            tree.update(relative.encode())
            tree.update(b"\0")
            tree.update(digest.encode())
            tree.update(b"\n")
        files.sort(key=lambda item: item["path"])
        packages[package] = {
            "name": document["name"],
            "version": document.get("version"),
            "manifest_sha256": _sha256(manifest),
            "file_count": len(files),
            "tree_sha256": tree.hexdigest(),
            "files": files,
        }
    return packages


# ---------------------------------------------------------------------------
# CLI discovery


def _strip_ansi(text: str) -> str:
    return re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text)


def _parse_option_line(line: str) -> tuple[str, str] | None:
    # Commander and clap both indent options by two spaces.  A description can
    # wrap onto later lines, so only parse the first line here.
    match = re.match(r"^\s{2,}(.+?)\s{2,}(.*)$", line)
    if not match:
        # Commander omits the description column for e.g. host add --label.
        # Don't turn an indented continuation ("--format json)") into a flag.
        bare = re.fullmatch(r" {2,6}(-[\w-]+(?:, --[\w-]+)?(?: (?:<[^>]+>|\[[^\]]+\]))?)\s*", line)
        return (bare.group(1), "") if bare else None
    head, description = match.group(1).strip(), match.group(2).strip()
    if not head.startswith("-"):
        return None
    return head, description


def _split_option_spellings(head: str) -> list[str]:
    return [part.strip() for part in re.split(r",\s*", head) if part.strip()]


def _option_record(head: str, description: str) -> dict[str, Any]:
    spellings = _split_option_spellings(head)
    names = [re.match(r"(--?[\w-]+)", item).group(1) for item in spellings if re.match(r"(--?[\w-]+)", item)]
    value_name: str | None = None
    value_required = False
    for item in spellings:
        value = re.search(r"([<\[])([^>\]]+)[>\]]", item)
        if value:
            value_name = value.group(2)
            value_required = value.group(1) == "<"
            break
    long_name = next((name for name in names if name.startswith("--")), None)
    canonical = long_name or (names[0] if names else head)
    default: Any = None
    default_match = re.search(r"\(default:\s*([^)]*)\)", description, re.I)
    if default_match:
        raw = default_match.group(1).strip().strip('"\'')
        if raw.lower() == "true":
            default = True
        elif raw.lower() == "false":
            default = False
        else:
            default = raw
    choices_match = re.search(r"(?:options?|values?):\s*([^()]+)", description, re.I)
    choices = None
    if choices_match:
        choices = [item.strip().strip('"\'') for item in choices_match.group(1).split(",") if item.strip()]
    return {
        "id": canonical,
        "spellings": sorted(names),
        "short": next((name for name in names if len(name) == 2 and name.startswith("-")), None),
        "long": long_name,
        "value": value_name,
        "value_required": value_required,
        "default": default,
        "choices": choices,
        "description": re.sub(r"\s+", " ", description).strip(),
    }


def parse_cli_help(text: str, path: Sequence[str] = ()) -> dict[str, Any]:
    """Parse one Commander/clap help page without depending on formatting width."""
    text = _strip_ansi(text).replace("\r\n", "\n")
    lines = text.splitlines()
    usage = next((line.strip() for line in lines if line.startswith("Usage:")), None)
    sections: dict[str, list[tuple[str, str]]] = {"Options": [], "Commands": []}
    current: str | None = None
    pending: tuple[str, str] | None = None
    for raw in lines:
        heading = raw.strip().rstrip(":")
        if heading in sections:
            if pending and current:
                sections[current].append(pending)
                pending = None
            current = heading
            continue
        if current is None:
            continue
        parsed = _parse_option_line(raw) if current == "Options" else None
        if current == "Commands":
            # Only the command column can start a row. A missing description
            # is normal; deeper indents belong to the previous description.
            command_match = re.fullmatch(r"  ([\w:-]+(?:\|[\w:-]+)*(?: \S+)*)(?:\s{2,}(.*))?", raw)
            if command_match:
                if pending:
                    sections[current].append(pending)
                pending = (command_match.group(1), (command_match.group(2) or "").strip())
                continue
        if parsed:
            if pending:
                sections[current].append(pending)
            pending = parsed
        elif raw.strip() and pending and (raw.startswith(" ") or raw.startswith("\t")):
            pending = (pending[0], f"{pending[1]} {raw.strip()}".strip())
    if pending and current:
        sections[current].append(pending)

    options = [_option_record(head, description) for head, description in sections["Options"]]
    commands: list[dict[str, Any]] = []
    for signature, description in sections["Commands"]:
        tokens = signature.split()
        if not tokens:
            continue
        name, *aliases = tokens[0].split("|")
        commands.append({
            "name": name,
            **({"aliases": aliases} if aliases else {}),
            "signature": signature,
            "description": re.sub(r"\s+", " ", description).strip(),
        })
    return {
        "path": list(path),
        "usage": usage,
        "options": sorted(options, key=lambda item: item["id"]),
        "commands": sorted(commands, key=lambda item: item["name"]),
        "raw_sha256": hashlib.sha256(text.encode()).hexdigest(),
    }


def _find_cli_bin(upstream: Path) -> Path | None:
    candidate = upstream / "cli" / "bin" / "paseo"
    return candidate if candidate.is_file() else None


def _run_help(binary: Path, path: Sequence[str], timeout: float, runner: str | None = "node") -> tuple[int, str, str]:
    with tempfile.TemporaryDirectory(prefix="paseo-parity-cli-") as temporary:
        home = Path(temporary)
        env = os.environ.copy()
        env.update({
            "HOME": str(home),
            "PASEO_HOME": str(home / "paseo"),
            "PASEO_DISABLE_UPDATE_CHECK": "1",
            "NO_COLOR": "1",
            "FORCE_COLOR": "0",
        })
        command = ([runner, str(binary)] if runner else [str(binary)]) + [*path, "--help"]
        try:
            completed = subprocess.run(
                command,
                cwd=str(home),
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return 124, "", f"help probe timed out after {timeout:.1f}s"
        except OSError as exc:
            message = exc.strerror or exc.__class__.__name__
            return 127, "", f"help probe could not start: {message}"
        return completed.returncode, completed.stdout, completed.stderr


def _discover_cli_binary(binary: Path, runner: str | None, timeout: float, max_pages: int, max_seconds: float) -> dict[str, Any]:
    pages: dict[tuple[str, ...], dict[str, Any]] = {}
    queue: list[tuple[str, ...]] = [()]
    failures: list[dict[str, Any]] = []
    deadline = time.monotonic() + max_seconds
    while queue and len(pages) < max_pages:
        remaining_seconds = deadline - time.monotonic()
        if remaining_seconds <= 0:
            failures.append({"reason": "CLI help capture time budget reached", "remaining": [list(item) for item in queue]})
            break
        path = queue.pop(0)
        returncode, stdout, stderr = _run_help(binary, path, min(timeout, remaining_seconds), runner)

        output = stdout if stdout.strip() else stderr
        if returncode != 0:
            failures.append({"path": list(path), "returncode": returncode, "reason": "CLI help capture exited unsuccessfully"})
            continue
        page = parse_cli_help(output, path)
        if not page.get("usage"):
            failures.append({"path": list(path), "returncode": returncode, "reason": "CLI help output has no Usage header"})
            continue
        page["returncode"] = returncode
        page["stderr_tail"] = ""
        pages[path] = page
        for command in page["commands"]:
            child = (*path, command["name"])
            if child not in pages and child not in queue and command["name"] != "help":
                queue.append(child)
    if queue and len(pages) >= max_pages:
        failures.append({"reason": "help page limit reached", "remaining": [list(item) for item in queue]})
    return {
        "available": bool(pages),
        "binary": "cli/bin/paseo" if runner else binary.name,
        "page_count": len(pages),
        "failures": failures,
        "pages": [pages[key] for key in sorted(pages)],
    }


def discover_cli(upstream: Path, timeout: float = 10.0, max_pages: int = 256, max_seconds: float = 60.0) -> dict[str, Any]:
    binary = _find_cli_bin(upstream)
    if binary is None:
        return {"available": False, "reason": "@getpaseo/cli/bin/paseo is missing", "pages": []}
    return _discover_cli_binary(binary, "node", timeout, max_pages, max_seconds)


def discover_rust_cli(binary: Path, timeout: float = 10.0, max_pages: int = 256, max_seconds: float = 60.0) -> dict[str, Any]:
    binary = binary.resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        return {"available": False, "reason": "Rust CLI executable is missing or not executable", "pages": [], "failures": []}
    before = _sha256(binary)
    capture = _discover_cli_binary(binary, None, timeout, max_pages, max_seconds)
    if _sha256(binary) != before:
        raise MatrixError("Rust CLI executable changed during help capture")
    capture["binary_sha256"] = before
    return capture


def _rust_block(text: str, marker: str, name: str) -> str | None:
    start_match = re.search(rf"\b{re.escape(marker)}\s+{re.escape(name)}\b[^{{]*\{{", text)
    if not start_match:
        return None
    start = start_match.end() - 1
    depth = 0
    in_string = False
    escaped = False
    for index in range(start, len(text)):
        char = text[index]
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1:index]
    return None


def _rust_enum_variants(block: str) -> list[dict[str, Any]]:
    variants: list[dict[str, Any]] = []
    # This intentionally handles the derive-friendly forms used by args.rs;
    # nested blocks are retained for recursive extraction by the caller.
    for match in re.finditer(r"(?m)^\s*([A-Za-z][A-Za-z0-9_]*)\s*(\([^\n]*\)|\{)", block):
        name = match.group(1)
        if name in {"Self", "Some", "None"}:
            continue
        variants.append({"name": _camel_to_kebab(name), "rust_name": name, "offset": match.start()})
    return variants


def _rust_struct_contracts(args_path: Path, text: str) -> dict[str, dict[str, Any]]:
    structs: dict[str, dict[str, Any]] = {}
    for match in re.finditer(r"(?m)^pub\s+struct\s+(\w+)\s*\{", text):
        name = match.group(1)
        block = _rust_block(text[match.start():], "struct", name)
        if block is None:
            continue
        fields: list[dict[str, Any]] = []
        pending_attrs: list[str] = []
        for line_no, line in enumerate(block.splitlines(), start=_line_number(text, match.start())):
            attr = re.search(r"#\[arg\(([^]]+)\)\]", line)
            if attr:
                pending_attrs.append(attr.group(1))
                continue
            field = re.match(r"\s*pub\s+(\w+)\s*:\s*([^,]+),?", line)
            if not field:
                continue
            field_name, rust_type = field.group(1), field.group(2).strip()
            attrs = ", ".join(pending_attrs)
            pending_attrs = []
            long_match = re.search(r"\blong(?:\s*=\s*\"([^\"]+)\")?", attrs)
            long_name = long_match.group(1) if long_match and long_match.group(1) else _camel_to_kebab(field_name)
            short_match = re.search(r"\bshort\s*=\s*'([^']+)'", attrs)
            alias_match = re.search(r"\balias\s*=\s*\"([^\"]+)\"", attrs)
            choices_match = re.search(r"value_parser\s*=\s*\[([^]]+)\]", attrs)
            choices = None
            if choices_match:
                choices = re.findall(r'"([^"]+)"', choices_match.group(1))
            fields.append({
                "name": field_name,
                "long": f"--{long_name}" if long_name else None,
                "short": f"-{short_match.group(1)}" if short_match else None,
                "aliases": [f"--{alias_match.group(1)}"] if alias_match else [],
                "required": "required = true" in attrs,
                "repeatable": rust_type.startswith("Vec<"),
                "value": not (rust_type == "bool" or rust_type.startswith("bool")),
                "default": None,
                "choices": choices,
                "source": _source(args_path, args_path.parent.parent.parent, line_no),
            })
        structs[name] = {"name": name, "fields": fields}
    return structs


def extract_rust_cli(root: Path) -> dict[str, Any]:
    args_path = root / "crates/paseo-cli/src/args.rs"
    if not args_path.is_file():
        return {"available": False, "reason": "crates/paseo-cli/src/args.rs is missing", "commands": [], "structs": {}}
    text = _read_text(args_path)
    structs = _rust_struct_contracts(args_path, text)
    enums: dict[str, list[dict[str, Any]]] = {}
    for name in re.findall(r"(?m)^pub\s+enum\s+(\w+)\s*\{", text):
        block = _rust_block(text, "enum", name)
        if block is not None:
            enums[name] = _rust_enum_variants(block)

    def enum_commands(enum_name: str, prefix: tuple[str, ...] = ()) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for variant in enums.get(enum_name, []):
            command_path = (*prefix, variant["name"])
            result.append({"path": list(command_path), "name": variant["name"], "enum": enum_name})
        return result

    command_pages = enum_commands("Command")
    # Add nested subcommands.  This is intentionally based on the source type
    # references rather than a hardcoded upstream command list.
    nested = {"Workspace": "WorkspaceCommand", "Project": "ProjectCommand", "Daemon": "DaemonCommand", "Host": "HostCommand", "Agent": "AgentCommand"}
    expanded: list[dict[str, Any]] = []
    for item in command_pages:
        expanded.append(item)
        child_enum = nested.get(item["enum"] if item["name"] in nested else item["name"].title())
        if child_enum:
            expanded.extend(enum_commands(child_enum, tuple(item["path"])))
    # The mapping above is easier to audit when the variant is PascalCase in
    # source; normalize direct lookup for all known parent names.
    expanded = []
    for item in command_pages:
        expanded.append(item)
        child_enum = nested.get(item["name"].title())
        if child_enum:
            expanded.extend(enum_commands(child_enum, tuple(item["path"])))
    return {
        "available": True,
        "source": "crates/paseo-cli/src/args.rs",
        "commands": sorted(expanded, key=lambda item: tuple(item["path"])),
        "structs": structs,
        "enums": {key: value for key, value in sorted(enums.items())},
    }


# ---------------------------------------------------------------------------
# TypeScript schema and WS contract discovery

_SCHEMA_DECL = re.compile(r"(?m)^[ \t]*(?P<prefix>(?:export[ \t]+)?declare[ \t]+const)[ \t]+(?P<name>[A-Za-z_$][\w$]*Schema)[ \t]*:")
_NEXT_DECL = re.compile(r"(?m)^[ \t]*(?:(?:export[ \t]+)?declare[ \t]+(?:const|function)|export[ \t]+(?:type|interface)|declare[ \t]+(?:type|interface))[ \t]+")
_FIELD = re.compile(r"^(?P<indent>\s+)(?P<name>[A-Za-z_$][\w$]*)\??\s*:\s*(?P<expr>z\..*?(?:;|\{))\s*$")
_WIRE_UNIONS = {
    "WSInboundMessageSchema", "WSOutboundMessageSchema", "WSTunnelHandshakeResponseSchema",
    "SessionInboundMessageSchema", "SessionOutboundMessageSchema",
}
_TOP_TAG = re.compile(r'^    type: z\.ZodLiteral<"([^"]+)">;', re.M)


def _schema_type(expression: str) -> tuple[str, bool, bool, bool]:
    """Read the outer type, not an array element, record key or union member."""
    expr = expression.strip().rstrip(";")
    wrappers = []
    while match := re.match(r"z\.Zod(Optional|Nullable|Default)<", expr):
        wrappers.append(match[1].lower())
        expr = expr[match.end():]
    head = re.match(r"z\.Zod(\w+)", expr)
    label = _camel_to_kebab(head[1]) if head else "schema"
    if label == "literal" and (literal := re.match(r"z\.ZodLiteral<([^>]+)>", expr)):
        label += ":" + literal[1]
    for wrapper in reversed(wrappers):
        label = f"{wrapper}<{label}>"
    return label, "optional" in wrappers, "nullable" in wrappers, "default" in wrappers


def _schema_blocks(path: Path, root: Path) -> Iterator[dict[str, Any]]:
    text = _read_text(path)
    relative_path = _relative(path, root)
    matches = list(_SCHEMA_DECL.finditer(text))
    # Index declaration starts exactly once.  Searching the remaining file for
    # the next declaration once per schema is quadratic for the large v0.21
    # messages.d.ts (several thousand declarations).
    declaration_starts = [candidate.start() for candidate in _NEXT_DECL.finditer(text)]
    line_starts = [0, *(candidate.end() for candidate in re.finditer("\\n", text))]
    for match in matches:
        next_index = bisect_right(declaration_starts, match.start())
        end = declaration_starts[next_index] if next_index < len(declaration_starts) else len(text)
        base_line = bisect_right(line_starts, match.start())
        block = text[match.start():end]
        schema_name = match.group("name")
        source = {"path": relative_path, "line": base_line}
        # The published .d.ts expands each union into all its alternatives.
        # Its first literal isn't the discriminator of a standalone schema.
        tags = _TOP_TAG.findall(block)
        if schema_name in _WIRE_UNIONS:
            yield {"schema": schema_name, "members": tags, "wire": None, "fields": [], "source": source}
            continue
        if len(tags) != 1:
            continue
        envelope = schema_name in {"WSSessionInboundSchema", "WSSessionOutboundSchema"}
        fields: list[dict[str, Any]] = []
        stack: list[tuple[int, list[str]]] = []
        for local_line, line in enumerate(block.splitlines(), start=1):
            field = _FIELD.match(line)
            if not field:
                continue
            indent = len(field.group("indent").replace("\t", "    "))
            if envelope and indent > 4:
                continue  # Each session message has its own row.
            name = field.group("name")
            expression = field.group("expr").strip()
            while stack and stack[-1][0] >= indent:
                stack.pop()
            path_parts = [*stack[-1][1], name] if stack else [name]
            kind, optional, nullable, defaulted = _schema_type(expression)
            absolute_line = base_line + local_line - 1
            fields.append({
                "path": ".".join(path_parts),
                "name": name,
                "type": kind,
                "required": not optional and not defaulted,
                "nullable": nullable,
                "defaulted": defaulted,
                "source": {"path": relative_path, "line": absolute_line},
            })
            if expression.endswith("{"):
                stack.append((indent, path_parts))
        yield {"schema": schema_name, "wire": tags[0], "fields": fields, "source": source}


def _schema_catalog(upstream: Path) -> list[dict[str, Any]]:
    protocol = upstream / "protocol" / "dist"
    if not protocol.is_dir():
        raise MatrixError(f"missing protocol dist: {protocol}")
    records: list[dict[str, Any]] = []
    membership: dict[str, list[str]] = defaultdict(list)
    seen = set()
    for path in _iter_regular_files(protocol, (".d.ts",)):
        for record in _schema_blocks(path, upstream):
            if "members" not in record:
                records.append(record)
                continue
            union, members = record["schema"], record["members"]
            if (path != protocol / "messages.d.ts" or union in seen or not members
                    or len(set(members)) != len(members)):
                raise MatrixError(f"ambiguous or empty wire union: {union}")
            seen.add(union)
            for wire in members:
                membership[wire].append(union)
    if seen != _WIRE_UNIONS:
        raise MatrixError(f"missing wire unions: {sorted(_WIRE_UNIONS - seen)}")
    # Multiple aliases can export the same wire schema.  Prefer messages.d.ts,
    # then the record with the richest field set, while retaining source list.
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        wire = record["wire"]
        if wire in membership:
            grouped[wire].append(record)
    if absent := membership.keys() - grouped.keys():
        raise MatrixError(f"missing standalone wire schemas: {sorted(absent)}")
    result: list[dict[str, Any]] = []
    for wire, candidates in grouped.items():
        candidates.sort(key=lambda item: ("messages.d.ts" not in item["source"]["path"], -len(item["fields"]), item["schema"]))
        chosen = dict(candidates[0])
        sources = []
        for candidate in candidates:
            if candidate["source"] not in sources:
                sources.append(candidate["source"])
        chosen["sources"] = sources
        chosen["unions"] = sorted(membership[wire])
        if len(candidates) > 1:
            # WS ping/pong have no session requestId/payload. Keep both shapes.
            chosen["alternatives"] = candidates[1:]
        chosen["id"] = f"ws:{wire}"
        chosen["kind"] = _wire_kind(wire)
        chosen["name"] = wire
        result.append(chosen)
    return sorted(result, key=lambda item: item["id"])


def _wire_kind(wire: str) -> str:
    lowered = wire.lower()
    if lowered.endswith("request") or re.fullmatch(r"(?:chat|loop|schedule)/[^/]+", lowered):
        return "request"
    if lowered.endswith("response"):
        return "response"
    if ".event" in lowered or lowered.endswith("_event") or lowered in {"agent_stream", "timeline", "error"}:
        return "event"
    return "message"


def _rust_wire_type(expression: str) -> str:
    value = expression.strip()
    for wrapper, label in (("Optional", "optional"), ("Nullable", "nullable")):
        prefix = f"{wrapper}<"
        if value.startswith(prefix) and value.endswith(">"):
            return f"{label}<{_rust_wire_type(value[len(prefix):-1])}>"
    if value.startswith("Vec<") and value.endswith(">"):
        return "array"
    if value.startswith(("BTreeMap<", "HashMap<")):
        return "record"
    base = value.rsplit("::", 1)[-1]
    if base in {"String", "str"}:
        return "string"
    if base == "bool":
        return "boolean"
    if base in {"u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize", "f32", "f64"}:
        return "number"
    if base in {"Value", "serde_json::Value"}:
        return "unknown"
    return "unknown"


def _rust_generated_contract(root: Path) -> dict[str, Any]:
    path = root / "crates/paseo-protocol/src/generated.rs"
    if not path.is_file():
        return {"available": False, "wire_names": [], "fields": {}, "sources": []}
    text = _read_text(path)
    literal_types: dict[str, set[str]] = defaultdict(set)
    literal_re = re.compile(r"wire_literals!\s*\{\s*(\w+)\s*\{(?P<body>.*?)\}\s*\}", re.S)
    for match in literal_re.finditer(text):
        type_name = match.group(1)
        for value in re.findall(r'"([^"\\]+)"\s*=>', match.group("body")):
            literal_types[value].add(type_name)
    struct_tag_types: dict[str, str] = {}
    struct_fields: dict[str, list[dict[str, Any]]] = {}
    struct_re = re.compile(r"wire_struct!\s*\{\s*(\w+)\s*,\s*\d+\s*,\s*\{(?P<body>.*?)\}\s*\}", re.S)
    for match in struct_re.finditer(text):
        struct = match.group(1)
        body = match.group("body")
        type_field = re.search(r"(?:r#)?type\s*:\s*([A-Za-z_][A-Za-z0-9_]*)", body)
        if type_field:
            struct_tag_types[struct] = type_field.group(1)
        fields: list[dict[str, Any]] = []
        pending_rename: str | None = None
        lines = body.splitlines()
        base_line = _line_number(text, match.start())
        for index, line in enumerate(lines):
            rename = re.search(r"serde\(rename\s*=\s*\"([^\"]+)\"", line)
            if rename:
                pending_rename = rename.group(1)
            field = re.match(r"\s*(?:r#)?(\w+)\s*:\s*([^,]+),?", line)
            if not field:
                continue
            rust_name, rust_type = field.group(1), field.group(2).strip()
            json_name = pending_rename or _camel_to_snake(rust_name)
            pending_rename = None
            optional = rust_type.startswith("Optional<")
            nullable = "Nullable<" in rust_type
            fields.append({
                "path": json_name,
                "name": json_name,
                "type": _rust_wire_type(rust_type),
                "required": not optional,
                "nullable": nullable,
                "source": _source(path, root, base_line + index),
            })
        struct_fields[struct] = fields
    wire_fields: dict[str, list[dict[str, Any]]] = {}
    for wire, type_names in literal_types.items():
        matching_types = set(type_names)
        for struct, tag_type in struct_tag_types.items():
            if tag_type in matching_types:
                wire_fields[wire] = struct_fields[struct]
                break
    # Fallback: all wire names are still valuable even when a macro shape is
    # too unusual to map to a struct.
    return {
        "available": True,
        "source": "crates/paseo-protocol/src/generated.rs",
        "wire_names": sorted(literal_types),
        "fields": wire_fields,
        "literal_types": {key: sorted(value) for key, value in sorted(literal_types.items())},
    }


def _route_strings(root: Path) -> dict[str, list[dict[str, Any]]]:
    routes: dict[str, list[dict[str, Any]]] = defaultdict(list)
    source_root = root / "crates/paseo-daemon/src"
    if not source_root.is_dir():
        return routes
    pattern = re.compile(r'"([A-Za-z][A-Za-z0-9_.-]*(?:request|response|event|changed|update|stream|delta|complete|error)[A-Za-z0-9_.-]*)"')
    for path in _iter_regular_files(source_root, (".rs",)):
        if "test" in path.name or "tests" in path.parts:
            continue
        text = _read_text(path)
        for match in pattern.finditer(text):
            value = match.group(1)
            routes[value].append(_source(path, root, _line_number(text, match.start())))
    return routes


def _rust_json_fields(root: Path) -> dict[str, list[dict[str, Any]]]:
    fields: dict[str, list[dict[str, Any]]] = defaultdict(list)
    roots = [root / "crates/paseo-daemon/src", root / "crates/paseo-storage/src"]
    key_pattern = re.compile(r'"([A-Za-z][A-Za-z0-9_-]{1,})"\s*:')
    for source_root in roots:
        for path in _iter_regular_files(source_root, (".rs",)):
            if "test" in path.name or "tests" in path.parts:
                continue
            text = _read_text(path)
            for match in key_pattern.finditer(text):
                key = match.group(1)
                fields[key].append(_source(path, root, _line_number(text, match.start())))
            for match in re.finditer(r'#\[serde\(rename\s*=\s*"([^"]+)"\)\]', text):
                fields[match.group(1)].append(_source(path, root, _line_number(text, match.start())))
    return fields


# Lex the small set of literal-producing sites instead of uppercasing
# helper names (e.g. invalid() sets INVALID_REQUEST, not INVALID).
_RUST_ERROR_TOKEN = re.compile(r"""
    //[^\n]* | /\*.*?\*/
    | \b(?:br|r)(?P<hashes>\#*)".*?"(?P=hashes)
    | '(?:\\.|[^'\\\n])'
    | (?P<test>\#\s*\[\s*(?:cfg\s*\(\s*test\s*\)|(?:tokio::)?test(?:\([^]]*\))?)\s*\])
    | (?:(?P<constructor>\b(?:CliError::new|DispatchError::coded))\s*\(
        | (?P<field>\bcode|"code")\s*:)
      \s*"(?P<literal>[A-Za-z][A-Za-z0-9_.-]*)"(?=\s*[,}])
    | "(?:\\.|[^"\\])*"
    | [{};]
""", re.VERBOSE | re.DOTALL)


def _rust_error_literals(text: str) -> Iterator[tuple[str, int, str]]:
    """Inventory direct literals only, not dynamic codes, wrappers or test examples."""
    test_depth: int | None = None
    for token in _RUST_ERROR_TOKEN.finditer(text):
        if test_depth is not None:
            if token[0] == "{":
                test_depth += 1
            elif (token[0] == "}" and test_depth == 1) or (token[0] == ";" and test_depth == 0):
                test_depth = None
            elif token[0] == "}":
                test_depth -= 1
        elif token["test"]:
            test_depth = 0
        elif token["literal"]:
            syntax = token["constructor"] or ("field.code" if token["field"] == "code" else "json.code")
            yield token["literal"], _line_number(text, token.start("literal")), syntax


def _rust_error_codes(root: Path) -> dict[str, list[dict[str, Any]]]:
    codes: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for base in (root / "crates/paseo-daemon/src", root / "crates/paseo-cli/src"):
        for path in _iter_regular_files(base, (".rs",)):
            if (path.is_symlink() or {"test", "tests"}.intersection(path.relative_to(base).parts)
                    or re.search(r"(?:^|_)tests?(?:_|$)", path.stem)):
                continue
            for code, line, syntax in _rust_error_literals(_read_text(path)):
                codes[code].append({**_source(path, root, line), "syntax": syntax})
    return codes


def _looks_like_error_code(code: str) -> bool:
    upper = code.upper()
    return "_" in upper and any(marker in upper for marker in _ERROR_MARKERS)


def _upstream_error_codes(upstream: Path) -> dict[str, list[dict[str, Any]]]:
    codes: dict[str, list[dict[str, Any]]] = defaultdict(list)
    # Only two reviewed server files, never the embedded Expo UI or dependencies.
    for relative in upstream_errors.SERVER_FILES:
        for code, site in upstream_errors.server_literals(relative, _read_text(upstream / relative)):
            codes[code].append(site)
    candidates: list[Path] = []
    for package in ("protocol", "client"):
        candidates.extend(_iter_regular_files(upstream / package / "dist", (".d.ts",)))
    candidates.extend(_iter_regular_files(upstream / "cli" / "dist", (".js", ".d.ts")))
    for path in candidates:
        text = _read_text(path)
        relative_path = _relative(path, upstream)
        line_starts = [0, *(candidate.end() for candidate in re.finditer("\\n", text))]
        forwarders = upstream_errors.prompt_forwarders(text) if path.suffix == ".js" else {}
        # Uppercase CLI/RPC codes are quoted in the bundled distribution.
        for match in re.finditer(r'"([A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)"', text):
            code = match.group(1)
            if _looks_like_error_code(code):
                source = {"path": relative_path, "line": bisect_right(line_starts, match.start())}
                if match.start() in forwarders:
                    source["forwarder"] = forwarders[match.start()]
                codes[code].append(source)
        # Protocol error payloads also use lower-case discriminators.
        for match in re.finditer(r'\bcode\s*:\s*(?:z\.ZodLiteral<)?["\']([a-z][a-z0-9_.-]+)["\']', text):
            code = match.group(1)
            if code not in {"status", "type", "kind", "name"}:
                codes[code].append({"path": relative_path, "line": bisect_right(line_starts, match.start())})
    return codes


def _retryability(code: str) -> str:
    upper = code.upper()
    if any(word in upper for word in ("TIMEOUT", "UNREACHABLE", "CONNECTION_LOST", "NOT_READY", "EPIPE", "LIVENESS")):
        return "retryable"
    if any(word in upper for word in ("INVALID", "NOT_FOUND", "UNSUPPORTED", "AUTH", "FORBIDDEN", "REQUIRED", "MISSING", "DENIED", "MISMATCH")):
        return "terminal"
    if "CONFLICT" in upper or "BUSY" in upper or "LIMIT" in upper:
        return "conditional"
    return "unknown"


def _error_catalog(codes: Mapping[str, Sequence[Mapping[str, Any]]], source_kind: str) -> list[dict[str, Any]]:
    return [
        {
            "id": f"error:{code}",
            "code": code,
            "source_kind": source_kind,
            "retryability": _retryability(code),
            "retryability_basis": "code-name heuristic; not semantic evidence",
            "sources": sorted(codes[code], key=lambda item: (item.get("path", ""), item.get("line", 0))),
        }
        for code in sorted(codes)
    ]


def _timeline_contract(schemas: Sequence[Mapping[str, Any]], root: Path, rust_generated: Mapping[str, Any]) -> dict[str, Any]:
    selected = []
    events: set[str] = set()
    fields: dict[str, dict[str, Any]] = {}
    for schema in schemas:
        token = f"{schema.get('schema', '')} {schema.get('wire', '')}".lower()
        if not any(word in token for word in ("timeline", "stream", "rewind", "provider_switch")):
            continue
        selected.append(schema)
        if schema.get("wire"):
            events.add(str(schema["wire"]))
        for field in schema.get("fields", []):
            # Rust JSON-site extraction has only bare names, not object paths.
            entry = fields.setdefault(field["name"], {"types": set(), "sources": []})
            entry["types"].add(field["type"])
            entry["sources"].append(field["source"])
    for wire, wire_fields in rust_generated.get("fields", {}).items():
        if not any(word in wire.lower() for word in ("timeline", "stream", "rewind", "provider_switch")):
            continue
        for field in wire_fields:
            entry = fields.setdefault(field["path"], {"types": set(), "sources": []})
            entry["types"].add(field["type"])
            entry["sources"].append(field["source"])
    rust_sources = [
        root / "crates/paseo-daemon/src/durable_timeline.rs",
        root / "crates/paseo-daemon/src/stream_capsule.rs",
        root / "crates/paseo-daemon/src/provider_runs.rs",
        root / "crates/paseo-daemon/src/provider_switch_runs.rs",
    ]
    rust_events: set[str] = set()
    rust_fields: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for path in rust_sources:
        if not path.is_file():
            continue
        text = _read_text(path)
        for match in re.finditer(r'"(timeline|agent_stream|agent\.timeline\.[^"]+|turn_[a-z_]+|provider_switch|permission_requested|tool_call|assistant|user|reasoning)"', text):
            rust_events.add(match.group(1))
        for match in re.finditer(r'"([A-Za-z][A-Za-z0-9_-]{1,})"\s*:', text):
            key = match.group(1)
            rust_fields[key].append(_source(path, root, _line_number(text, match.start())))
    return {
        "upstream": {
            "schemas": [schema["schema"] for schema in selected],
            "events": sorted(events),
            "fields": {
                key: {"types": sorted(value["types"]), "sources": value["sources"]}
                for key, value in sorted(fields.items())
            },
        },
        "rust": {
            "events": sorted(rust_events),
            "fields": {key: sources for key, sources in sorted(rust_fields.items())},
        },
    }


def _config_contract(schemas: Sequence[Mapping[str, Any]], root: Path, rust_fields: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, Any]:
    selected = []
    upstream_fields: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for schema in schemas:
        token = f"{schema.get('schema', '')} {schema.get('source', {}).get('path', '')}".lower()
        if "config" not in token:
            continue
        selected.append(schema)
        for field in schema.get("fields", []):
            upstream_fields[field["name"]].append({
                "schema": schema["schema"],
                "path": field["path"],
                "type": field["type"],
                "required": field["required"],
                "nullable": field["nullable"],
                "source": field["source"],
            })
    rust_selected: dict[str, Sequence[Mapping[str, Any]]] = {}
    config_words = ("config", "pairing", "server", "home", "daemon_password", "relay")
    for key, sources in rust_fields.items():
        if any(any(word in str(source.get("path", "")).lower() for word in config_words) for source in sources):
            rust_selected[key] = sources
    return {
        "schemas": [
            {"schema": schema["schema"], "source": schema["source"], "field_count": len(schema.get("fields", []))}
            for schema in selected
        ],
        "fields": {key: value for key, value in sorted(upstream_fields.items())},
        "rust_fields": {key: value for key, value in sorted(rust_selected.items())},
    }


def extract_rust_contract(root: Path) -> dict[str, Any]:
    root = root.resolve()
    generated = _rust_generated_contract(root)
    routes = _route_strings(root)
    rust_fields = _rust_json_fields(root)
    return {
        "cli": extract_rust_cli(root),
        "ws": {
            "wire_names": generated.get("wire_names", []),
            "fields": generated.get("fields", {}),
            "routes": {key: value for key, value in sorted(routes.items())},
            "source": generated.get("source"),
            "available": generated.get("available", False),
        },
        "errors": _error_catalog(_rust_error_codes(root), "rust"),
        "timeline": {
            "events": sorted({key for key in routes if "timeline" in key or "stream" in key or key.startswith("turn_")}),
            "fields": {
                key: value
                for key, value in sorted(rust_fields.items())
                if key in {"type", "provider", "turnId", "seq", "epoch", "item", "payload", "event", "status", "error", "text", "message", "role", "content", "toolCallId", "toolName", "nextTurnPending", "activeSegmentStartSeq"}
            },
        },
        "config": {"fields": {key: value for key, value in sorted(rust_fields.items())}},
    }


def discover_upstream(upstream: Path, cli_timeout: float = 10.0, cli_time_budget: float = 60.0) -> dict[str, Any]:

    upstream = upstream.resolve()
    if not upstream.is_dir():
        raise MatrixError(f"upstream directory is missing: {upstream}")
    packages = _package_inventory(upstream)
    schemas = _schema_catalog(upstream)
    generated_stub = {"fields": {}}
    timeline = _timeline_contract(schemas, Path("."), generated_stub)
    upstream_errors = _upstream_error_codes(upstream)
    config = _config_contract(schemas, Path("."), {})
    return {
        "schema_version": SCHEMA_VERSION,
        "extractor": EXTRACTOR_VERSION,
        "upstream": {
            "root": "node_modules/@getpaseo",
            "packages": packages,
            "versions": {name: value["version"] for name, value in packages.items()},
        },
        "cli": discover_cli(upstream, timeout=cli_timeout, max_seconds=cli_time_budget),
        "ws": {"interfaces": schemas},
        "errors": _error_catalog(upstream_errors, "upstream"),
        "timeline": timeline,
        "config": config,
    }


# ---------------------------------------------------------------------------
# Diffing and report generation


def _item_severity(category: str, item: Mapping[str, Any]) -> str:
    if category == "cli":
        path = ".".join(item.get("path", []))
        return "high" if path.split(".", 1)[0] in {"run", "send", "ls", "logs", "inspect", "stop", "archive", "workspace", "daemon", "status"} else "medium"
    if category == "ws":
        name = str(item.get("name", ""))
        return "critical" if any(token in name for token in ("hello", "agent.create", "send_agent", "fetch_agent", "daemon.get_status")) else "high"
    if category == "errors":
        return "high" if item.get("code") in {"AUTH_FAILED", "AUTH_REQUIRED", "DAEMON_UNREACHABLE", "INVALID_REQUEST", "UNSUPPORTED_REQUEST", "NOT_FOUND", "CONFLICT"} else "medium"
    if category == "timeline":
        return "high"
    if category == "config":
        return "high" if item.get("field", "").split(".", 1)[0] in {"relay", "mcp", "tools", "providers"} else "medium"
    return "medium"


def _oos(value: str) -> bool:
    lowered = value.lower()
    return any(word in lowered for word in _OOS_SCHEMA_WORDS)


def _repair(category: str, item: Mapping[str, Any], status: str) -> dict[str, Any]:
    identifier = str(item.get("name") or item.get("field") or item.get("id") or "unknown")
    if identifier.startswith(f"{category}:"):
        identifier = identifier[len(category) + 1:]
    item_id = str(item.get("id") or f"{category}:{identifier}")
    if category == "cli":
        targets = ["crates/paseo-cli/src/args.rs", "scripts/tests/test_parity_matrix.py"]
        command = " ".join(item.get("path", [])) or "根命令"
        action = f"在隔离 HOME 下重跑 {command} 的 --help，核对 {identifier}，并在 paseo-cli args/执行路径补齐与上游一致的命令或参数。"
        if item.get("kind") == "command" and status == "changed":
            reason = ", ".join(item["arguments"]["differences"])
            action = f"复核 {command} 的子页 Usage 差异（{reason}）；先在隔离环境验证参数解析，再决定是否修改 args.rs 或帮助文案。"
    elif category == "ws":
        targets = ["crates/paseo-daemon/src/dispatch.rs", "crates/paseo-protocol/src/generated.rs", "scripts/tests/test_parity_matrix.py"]
        action = f"为 {identifier} 补齐严格请求/响应字段、错误分支和临时 home/端口的 WS 回归；不要只放宽 JSON。"
    elif category == "errors":
        targets = ["crates/paseo-daemon/src/dispatch.rs", "crates/paseo-cli/src", "scripts/tests/test_parity_matrix.py"]
        action = f"对 {identifier} 固定 code、错误响应字段和可重试语义，补充正反例并确认日志不泄露凭据。"
        sites = (item.get("upstream") or {}).get("sources", [])
        if identifier in missing.PUBLIC_CODES and any(site.get("syntax") == "rpc_error.payload.code" for site in sites):
            targets = ["crates/paseo-daemon/src/dispatch.rs", "scripts/tests/test_parity_agent_missing.py"]
            cases = "refresh" if identifier == "agent_refresh_failed" else "archive、archive-uuid"
            action = (f"按 requests/agent-missing.json 的 {cases} 核对 {identifier}、requestType 与后置 activity_log；"
                      "不将条件回退码或通用处理错误替代所有未找到对象的响应。")
        elif any(site.get("syntax") == "throw new WorkspaceLabelError" for site in sites):
            targets = ["crates/paseo-daemon/src/dispatch.rs", "scripts/tests/test_parity_labels.py"]
            action = (f"按 requests/labels.json 复测 {identifier} 的 rpc_error 及关联 ID；"
                      "检查失败前后目录和工作区分配均未改变，不把错误当作成功空结果。")
        elif any(site.get("syntax") == "throw new SessionRequestError" for site in sites):
            targets = ["crates/paseo-daemon/src/dispatch.rs", "crates/paseo-daemon/tests/v021_directory.rs"]
            scopes = sorted({site["scope"] for site in sites if site.get("scope")})
            action = (f"对照 session.js 的 {', '.join(scopes) or 'SessionRequestError'} 分支，"
                      f"在临时 home 先验证 {identifier} 是否可达及捕获后的响应信封，勿直接替换通用错误码。")
    elif category == "timeline":
        targets = ["crates/paseo-daemon/src/durable_timeline.rs", "crates/paseo-storage/src", "scripts/tests/test_parity_matrix.py"]
        action = f"对 Timeline {identifier} 逐字段核对缺省/null/seq/epoch，并补充分页、事件顺序和重启后的隔离 fixture。"
    else:
        targets = ["crates/paseo-daemon/src/dispatch.rs", "crates/paseo-storage/src/home.rs", "scripts/tests/test_parity_matrix.py"]
        action = f"对配置项 {identifier} 明确读取、写入、默认值和未知字段保留规则，补充原子失败回归。"
    return {
        "id": f"repair:{item_id}",
        "item_id": item_id,
        "category": category,
        "subject": identifier,
        "status": status,
        "severity": item.get("severity") or _item_severity(category, item),
        "targets": targets,
        "action": action,
    }


def _page_map(cli: Mapping[str, Any]) -> dict[tuple[str, ...], Mapping[str, Any]]:
    return {tuple(page.get("path", [])): page for page in cli.get("pages", [])}


def _rust_page_map(cli: Mapping[str, Any]) -> dict[tuple[str, ...], Mapping[str, Any]]:
    result: dict[tuple[str, ...], Mapping[str, Any]] = {}
    for command in cli.get("commands", []):
        result[tuple(command.get("path", []))] = command
    return result


def _command_signature(pages: Mapping[tuple[str, ...], Mapping[str, Any]], path: tuple[str, ...]) -> str | None:
    if not path:
        return None
    parent = pages.get(path[:-1])
    if parent is None:
        return None
    command = next((item for item in parent.get("commands", []) if item.get("name") == path[-1]), None)
    signature = command.get("signature") if command else None
    return signature if isinstance(signature, str) else None


def _usage_contract(page: Mapping[str, Any], path: tuple[str, ...], parent: str | None) -> dict[str, Any]:
    """Prefer the child's Usage, not a clap parent listing that omits all operands."""
    usage = page.get("usage")
    parts = usage.split() if isinstance(usage, str) else []
    usage_path = tuple(token.partition("|")[0] for token in parts[2:2 + len(path)])
    if (len(parts) < 2 or parts[0] != "Usage:" or usage_path != path):
        return {"unverified": "missing_or_unrelated_usage"}
    tokens = parts[2 + len(path):]
    if any("|" in token for token in tokens):
        return {"unverified": "alternative_group"}
    options = {name: option for option in page.get("options", []) for name in option["spellings"]}
    positional: list[str] = []
    explicit: list[str] = []
    subcommand = None
    operands = iter(tokens)
    for token in operands:
        normalized = token.casefold()
        if normalized in {"[options]", "[option]"}:
            continue
        if normalized in {"[command]", "<command>"} and page.get("commands"):
            subcommand = normalized
        elif token in options:
            option = options[token]
            explicit.append(option["id"])
            if option.get("value") is not None:
                template = "<{}>" if option.get("value_required") else "[{}]"
                if next(operands, "").casefold() != template.format(option["value"]).casefold():
                    return {"unverified": "ambiguous_option_value"}
        elif re.fullmatch(r"(?:<[\w.-]+>|\[[\w.-]+\])(?:\.\.\.)?", token):
            positional.append(normalized)
        else:
            return {"unverified": "unsupported_usage"}
    parent_args = [p.casefold() for p in (parent or "").split()[1:]
                   if p.casefold() not in {"[options]", "[option]", subcommand}]
    if parent_args and parent_args != positional:
        return {"unverified": "conflicting_parent_signature"}
    return {"positional": positional, "explicit_options": sorted(explicit), "subcommand": subcommand}


def _compare_usage(
    path: tuple[str, ...], upstream_pages: Mapping, rust_pages: Mapping,
) -> tuple[str, dict[str, Any]]:
    arguments: dict[str, Any] = {"evidence": "child_usage"}
    for side, pages in (("upstream", upstream_pages), ("rust", rust_pages)):
        parent = _command_signature(pages, path)
        page = pages.get(path, {})
        arguments[side] = parent
        arguments[f"{side}_usage"] = page.get("usage")
        arguments[f"{side}_contract"] = _usage_contract(page, path, parent)
    left, right = arguments["upstream_contract"], arguments["rust_contract"]
    if "unverified" in left or "unverified" in right:
        return "unverified", arguments
    differences = [key for key in left if left[key] != right[key]]
    if "positional" in differences:
        def shape(tokens: list[str]) -> list[str]:
            return [re.sub(r"[\w-]+", "_", token) for token in tokens]

        before, after = left["positional"], right["positional"]
        if shape(before) == shape(after) and len(before) == 1:
            differences[differences.index("positional")] = "positional_label"
    arguments["differences"] = differences
    return ("changed" if differences else "match"), arguments


def compare_cli(upstream: Mapping[str, Any], rust: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    items: list[dict[str, Any]] = []
    repairs: list[dict[str, Any]] = []
    if not upstream.get("available") or upstream.get("failures"):
        items.append({
            "id": "cli:discovery",
            "kind": "capture",
            "name": "cli-help-discovery",
            "status": "unverified",
            "severity": "medium",
            "upstream": {"available": upstream.get("available", False), "failures": upstream.get("failures", [])},
            "rust": {"available": rust.get("available", False)},
        })
    upstream_pages = _page_map(upstream)
    rust_pages = _rust_page_map(rust)
    rust_help_pages = _page_map(rust.get("help_pages", {}))
    rust_pages.update({path: {"name": path[-1]} for path in rust_help_pages if path and path not in rust_pages})
    # Captured commands are runtime evidence even when source extraction misses
    # a clap alias or a command assembled outside the main enum.
    for parent_path, parent in rust_help_pages.items():
        for command in parent.get("commands", []):
            child_path = (*parent_path, command["name"])
            rust_pages[child_path] = command
    for path, page in sorted(upstream_pages.items()):
        if not path:
            continue
        identifier = ".".join(path)
        oos = path[0] in _OOS_COMMANDS
        if path not in rust_pages and path != ("help",):
            status = "oos" if oos else "missing"
            item = {"id": f"cli:{identifier}", "kind": "command", "name": identifier, "path": list(path), "status": status, "severity": "info" if oos else "high", "upstream": page.get("usage"), "rust": None}
            items.append(item)
            if status == "missing":
                repairs.append(_repair("cli", item, status))
            continue
        rust_command = rust_pages.get(path, {})
        status, arguments = _compare_usage(path, upstream_pages, rust_help_pages)
        item = {"id": f"cli:{identifier}", "kind": "command", "name": identifier, "path": list(path), "status": status, "severity": "info" if oos else _item_severity("cli", {"path": list(path)}), "upstream": page.get("usage"), "rust": rust_command}
        item["arguments"] = arguments
        items.append(item)
        if status == "changed":
            repairs.append(_repair("cli", item, status))
    # Compare normalized option records when both sides have a captured help
    # page. Source-only clap structs are not promoted to runtime-help evidence.
    for path, page in sorted(upstream_pages.items()):
        identifier = ".".join(path) if path else "root"
        rust_page = rust_help_pages.get(path)
        rust_options = {option.get("id"): option for option in rust_page.get("options", [])} if rust_page else {}
        upstream_options = {option.get("id"): option for option in page.get("options", [])}
        for option_id in sorted(set(upstream_options) | set(rust_options)):
            expected = upstream_options.get(option_id)
            actual = rust_options.get(option_id)
            if rust_page is None:
                status = "unverified"
            elif expected is None:
                status = "extra"
            elif actual is None:
                status = "missing"
            else:
                comparable = ("spellings", "value", "value_required", "default", "choices")
                status = "match" if all(expected.get(key) == actual.get(key) for key in comparable) else "changed"
            item = {
                "id": f"cli:{identifier}:option:{option_id}",
                "kind": "option",
                "name": option_id,
                "path": list(path),
                "status": status,
                "severity": "high" if status in {"missing", "changed"} else "medium",
                "upstream": expected,
                "rust": actual,
            }
            items.append(item)
            if status in {"missing", "changed"}:
                repairs.append(_repair("cli", item, status))
    return items, repairs


def _field_map(fields: Iterable[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    return {str(field.get("path") or field.get("name")): field for field in fields}


def compare_ws(upstream: Sequence[Mapping[str, Any]], rust: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    items: list[dict[str, Any]] = []
    repairs: list[dict[str, Any]] = []
    rust_names = set(rust.get("wire_names", []))
    rust_routes = rust.get("routes", {})
    rust_fields = rust.get("fields", {})
    for interface in sorted(upstream, key=lambda item: item.get("id", "")):
        wire = interface.get("wire") or interface.get("name")
        if not wire:
            continue
        protocol = wire in rust_names
        routed = wire in rust_routes
        if not protocol:
            status = "missing"
        elif interface.get("kind") == "request" and not routed:
            status = "missing"
        elif interface.get("kind") in {"response", "event"} and not routed:
            status = "unverified"
        else:
            status = "match"
        oos = _oos(str(wire))
        if oos and status == "missing":
            status = "oos"
        item = {
            "id": interface.get("id", f"ws:{wire}"),
            "kind": interface.get("kind", _wire_kind(str(wire))),
            "name": wire,
            "status": status,
            "severity": "info" if oos else _item_severity("ws", {"name": wire}),
            "upstream": {"schema": interface.get("schema"), "fields": interface.get("fields", []),
                         "sources": interface.get("sources", [interface.get("source")]),
                         "unions": interface.get("unions", [])},
            "rust": {"protocol": protocol, "routed": routed, "routes": rust_routes.get(wire, []), "fields": rust_fields.get(wire, [])},
        }
        if interface.get("alternatives"):
            item["upstream"]["alternatives"] = interface["alternatives"]
            if status == "match":
                item["status"] = status = "unverified"
        upstream_fields = _field_map(interface.get("fields", []))
        actual_fields = _field_map(rust_fields.get(wire, []))
        if protocol and upstream_fields:
            if actual_fields:
                # The Rust macro scanner sees only immediate struct members.
                # An opaque payload isn't evidence that every child is absent.
                absent = upstream_fields.keys() - actual_fields.keys()
                nested = {name for name in absent if "." in name}
                missing_fields = sorted(absent - nested)
                extra_fields = sorted(set(actual_fields) - set(upstream_fields))
                changed_fields = sorted(
                    name for name in set(upstream_fields) & set(actual_fields)
                    if (actual_fields[name].get("type") != "unknown" and upstream_fields[name].get("type") != actual_fields[name].get("type"))
                    or upstream_fields[name].get("required") != actual_fields[name].get("required")
                    or upstream_fields[name].get("nullable") != actual_fields[name].get("nullable")
                )
                item["field_diff"] = {"missing": missing_fields, "extra": extra_fields, "changed": changed_fields}
                unknown_types = sorted(nested | {name for name, field in actual_fields.items()
                                                 if name in upstream_fields and field.get("type") == "unknown"})
                if unknown_types:
                    item["field_diff"]["unverified"] = unknown_types
                if (missing_fields or extra_fields or changed_fields) and status == "match":
                    status = "changed"
                    item["status"] = status
                elif unknown_types and status == "match":
                    status = "unverified"
                    item["status"] = status
            else:
                # A wire literal alone proves that the tag is known, not that
                # Rust has a matching payload shape.  Preserve that evidence
                # gap instead of silently treating the route as compatible.
                item["field_diff"] = {"unverified": sorted(upstream_fields)}
                if status == "match":
                    status = "unverified"
                    item["status"] = status
        items.append(item)
        if status in {"missing", "changed"}:
            repairs.append(_repair("ws", item, status))
    return items, repairs


def compare_errors(upstream: Sequence[Mapping[str, Any]], rust: Sequence[Mapping[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    items: list[dict[str, Any]] = []
    repairs: list[dict[str, Any]] = []
    rust_map = {item.get("code"): item for item in rust}
    for source in upstream:
        code = source.get("code")
        actual = rust_map.get(code)
        upstream_semantics = source.get("semantic_evidence")
        rust_semantics = actual.get("semantic_evidence") if actual else None
        if actual is None:
            status = "missing"
        elif not isinstance(upstream_semantics, Mapping) or not upstream_semantics or not isinstance(rust_semantics, Mapping) or not rust_semantics:
            # Matching a string and matching the same name-based heuristic do
            # not establish error envelope, retry or redaction compatibility.
            status = "unverified"
        else:
            status = "match" if upstream_semantics == rust_semantics else "changed"
        item = {"id": f"error:{code}", "kind": "error", "name": code, "code": code, "status": status, "severity": _item_severity("errors", source), "upstream": source, "rust": actual}
        items.append(item)
        if status in {"missing", "changed"}:
            repairs.append(_repair("errors", item, status))
    for code, actual in sorted(rust_map.items()):
        if not any(item.get("code") == code for item in upstream):
            items.append({"id": f"error:{code}", "kind": "error", "name": code, "code": code, "status": "extra", "severity": "medium", "upstream": None, "rust": actual})
    return items, repairs


def compare_fields(category: str, upstream_fields: Mapping[str, Any], rust_fields: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    items: list[dict[str, Any]] = []
    repairs: list[dict[str, Any]] = []
    names = sorted(set(upstream_fields) | set(rust_fields))
    for name in names:
        in_upstream = name in upstream_fields
        in_rust = name in rust_fields
        status = "match" if in_upstream and in_rust else ("missing" if in_upstream else "extra")
        item = {"id": f"{category}:{name}", "kind": "field", "name": name, "field": name, "status": status, "severity": _item_severity(category, {"field": name}), "upstream": upstream_fields.get(name), "rust": rust_fields.get(name)}
        items.append(item)
        if status == "missing":
            repairs.append(_repair(category, item, status))
    return items, repairs


def compare_contracts(contracts: Mapping[str, Any], rust: Mapping[str, Any], allow: Iterable[str] = ()) -> dict[str, Any]:
    allowed = set(allow)
    cli_items, cli_repairs = compare_cli(contracts.get("cli", {}), rust.get("cli", {}))
    ws_items, ws_repairs = compare_ws(contracts.get("ws", {}).get("interfaces", []), rust.get("ws", {}))
    error_items, error_repairs = compare_errors(contracts.get("errors", []), rust.get("errors", []))
    up_timeline = contracts.get("timeline", {}).get("upstream", {})
    rust_timeline = rust.get("timeline", {})
    timeline_up_fields = up_timeline.get("fields", {})
    timeline_rust_fields = rust_timeline.get("fields", {})
    timeline_items, timeline_repairs = compare_fields("timeline", timeline_up_fields, timeline_rust_fields)
    up_config = contracts.get("config", {}).get("fields", {})
    rust_config = rust.get("config", {}).get("fields", {})
    config_items, config_repairs = compare_fields("config", up_config, rust_config)
    all_items = cli_items + ws_items + error_items + timeline_items + config_items
    repairs = cli_repairs + ws_repairs + error_repairs + timeline_repairs + config_repairs
    for item in all_items:
        if item["id"] in allowed:
            item["status"] = "allowed"
    for repair in repairs:
        if repair["id"] in allowed or repair["subject"] in allowed:
            repair["status"] = "allowed"
    counts = Counter(item["status"] for item in all_items)
    unresolved = [item for item in all_items if item["status"] not in {"match", "allowed", "oos", "unverified"}]
    return {
        "schema_version": SCHEMA_VERSION,
        "extractor": EXTRACTOR_VERSION,
        "cli_help_evidence": rust.get("cli", {}).get("help_evidence"),
        "status": "pass" if not unresolved else "differences",
        "summary": {key: counts[key] for key in sorted(counts)},
        "categories": {
            "cli": cli_items,
            "ws": ws_items,
            "errors": error_items,
            "timeline": timeline_items,
            "config": config_items,
        },
        "repairs": sorted(repairs, key=lambda item: (item["severity"], item["category"], item["id"])),
        "unresolved": [item["id"] for item in unresolved],
    }


# ---------------------------------------------------------------------------
# Trace normalization and endpoint safety for later live rounds


def normalize_observation(value: Any, key: str | None = None) -> Any:
    """Normalize only documented transport noise; keep semantic fields intact."""
    if isinstance(value, Mapping):
        return {str(item_key): normalize_observation(item_value, str(item_key)) for item_key, item_value in sorted(value.items(), key=lambda item: str(item[0]))}
    if isinstance(value, list):
        return [normalize_observation(item, key) for item in value]
    if key == "serverId" and isinstance(value, str) and re.fullmatch(r"<server:[1-9]\d*>", value):
        return value  # Already aliased across a restart; a change is evidence.
    if key in _VOLATILE_KEYS and value is not None and not isinstance(value, bool):
        if isinstance(value, str) and value:
            return "<volatile:string>"
        if isinstance(value, (int, float)):
            return "<volatile:number>"
    if isinstance(value, str) and key in {"cwd", "path", "directory", "socket", "nodePath"}:
        return "<path>" if value.startswith("/") else value
    if key == "listen" and isinstance(value, str) and re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}", value):
        return "127.0.0.1:<port>"
    return value


def _sensitive_key(key: str | None) -> bool:
    compact_key = re.sub(r"[^a-z0-9]", "", (key or "").lower())
    sensitive = ("password", "token", "secret", "authorization", "cookie", "credential", "privatekey", "sessionkey", "apikey")
    return compact_key == "envoverrides" or any(part in compact_key for part in sensitive)


def _redact_trace_value(value: Any, key: str | None = None) -> Any:
    if key == "envOverrides" and value == {}:
        return {}  # Preserve an explicitly empty environment without logging variable names.
    if _sensitive_key(key) and value is not None and not isinstance(value, bool):
        return "<redacted>"
    if isinstance(value, Mapping):
        return {str(item_key): _redact_trace_value(item_value, str(item_key)) for item_key, item_value in value.items()}
    if isinstance(value, list):
        return [_redact_trace_value(item) for item in value]
    if isinstance(value, str) and key in {"cwd", "path", "directory", "socket", "nodePath"} and value.startswith("/"):
        return "<path>"
    if isinstance(value, str) and key == "listen" and re.fullmatch(r"127\.0\.0\.1:[0-9]{1,5}", value):
        return "127.0.0.1:<port>"
    return value


def _trace_changes(expected: Any, actual: Any, path: str = "") -> Iterator[dict[str, str]]:
    """JSON Pointer locations; never copy raw values into the field index."""
    if isinstance(expected, Mapping) and isinstance(actual, Mapping):
        for key in sorted(expected.keys() | actual.keys()):
            child = path + "/" + key.replace("~", "~0").replace("/", "~1")
            if key not in actual:
                yield {"path": child, "status": "missing"}
            elif key not in expected:
                yield {"path": child, "status": "extra"}
            elif _sensitive_key(key):
                # Even the keys beneath an auth/secret dictionary may be sensitive.
                if _json_dump(expected[key]) != _json_dump(actual[key]):
                    yield {"path": child, "status": "changed"}
            else:
                yield from _trace_changes(expected[key], actual[key], child)
    elif isinstance(expected, list) and isinstance(actual, list):
        for index in range(max(len(expected), len(actual))):
            child = f"{path}/{index}"
            if index >= len(actual):
                yield {"path": child, "status": "missing"}
            elif index >= len(expected):
                yield {"path": child, "status": "extra"}
            else:
                yield from _trace_changes(expected[index], actual[index], child)
    elif expected != actual or isinstance(expected, bool) != isinstance(actual, bool):
        yield {"path": path, "status": "changed"}


def _local_node_probe(upstream: Path, module: str, digest: str, expression: str):
    # Execute only the reviewed v0.21 modules (Node builtins only), in a
    # separate process with no access to the daemon's actual reply.
    detector = (upstream / "server/dist/server/server" / module).read_bytes()
    if hashlib.sha256(detector).hexdigest() != digest:
        raise MatrixError("unexpected Node host detector")
    node = shutil.which("node")
    if not node:
        raise MatrixError("missing Node host probe runtime")
    result = subprocess.run(
        [node, "--input-type=module"], timeout=5, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={"PATH": os.defpath}, check=True,
        input=detector + f"\nconsole.log(JSON.stringify({expression}));\n".encode(),
    )
    return json.loads(result.stdout)


def _local_node_kind(upstream: Path) -> str | None:
    kind = _local_node_probe(upstream, "host-machine-kind.js",
                             "0699154a0d23abde54aac74385354d7778e2e4e6dcb66b047174e0b82801ed58",
                             "await detectHostMachineKind()")
    if kind not in (None, "desktop", "laptop", "mini", "workstation", "board", "cloud", "container", "server"):
        raise MatrixError("invalid local machine kind")
    return kind


def node_replay_expected(saved: list, upstream: Path) -> list:
    """Bind recorded Node handshakes to the local host for same-peer replay only."""
    from copy import deepcopy

    expected = deepcopy(saved)
    kind = _local_node_kind(upstream)
    hostname = socket.gethostname()
    if not hostname.strip():
        raise MatrixError("missing local hostname")
    for record in expected:
        if record.get("direction") != "response":
            continue
        message = record["message"]["message"]
        if message.get("type") == "daemon.get_status.response":
            # No extra listeners in the isolated daemon. Presence of a local
            # tailnet address only changes the available, disabled state.
            status = message["payload"]["tailscale"]
            if status.get("state") != "unavailable" or "ip" not in status or status["ip"] is not None:
                raise MatrixError("unreviewed Node network recording")
            address = _local_node_probe(upstream, "listeners.js",
                                        "85cc3eeb986e3deaebdfdc7ffe3d60923060837a33dd31a27b3af24235bedd66",
                                        "inspectTailscaleNetwork().addresses[0] ?? null")
            if address is not None:
                status.update(state="off", ip=address)
            continue
        if message.get("type") != "status" or message.get("payload", {}).get("status") != "server_info":
            continue
        payload = message["payload"]
        # Some vectors already verify the real local hostname before aliasing.
        if payload.get("hostname") != hosts.LABEL:
            recorded = payload.get("hostname")
            if (not isinstance(recorded, str) or hashlib.sha256(recorded.encode()).hexdigest() !=
                    "50016cdb4aa577ae4a404808b2cb65645323395f8ba9cf979ef2aabd6733f02f"):
                raise MatrixError("unreviewed Node recording host")
            payload["hostname"] = hostname
        if payload.pop("machineKind", None) != "cloud":
            raise MatrixError("unreviewed Node recording kind")
        if kind is not None:
            payload["machineKind"] = kind
    return expected


def compare_trace_records(upstream_records: Sequence[Mapping[str, Any]], rust_records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    def comparable(record: Mapping[str, Any]) -> Mapping[str, Any]:
        # Seeded event times are fixed inputs, not daemon clock noise.
        envelope = record.get("message")
        message = envelope.get("message") if isinstance(envelope, Mapping) else None
        payload = message.get("payload") if isinstance(message, Mapping) else None
        if isinstance(payload, Mapping) and (payload.get("agentId") == timeline.AGENT
                                             or directory.is_seeded_page(message)
                                             or workspace.is_seeded_reply(message)):
            return record
        return normalize_observation(record)

    left = [comparable(record) for record in upstream_records]
    right = [comparable(record) for record in rust_records]
    mismatches: list[dict[str, Any]] = []
    for index in range(max(len(left), len(right))):
        expected = left[index] if index < len(left) else None
        actual = right[index] if index < len(right) else None
        changes = list(_trace_changes(expected, actual))
        if changes:
            mismatches.append({"index": index, "changes": changes, "upstream": _redact_trace_value(expected), "rust": _redact_trace_value(actual)})
    return {"status": "match" if not mismatches else "different", "count": len(mismatches), "mismatches": mismatches}


def validate_endpoint(endpoint: str) -> tuple[str, int]:
    """Accept only explicit loopback WebSocket endpoints, never production port 6767."""
    if not endpoint or "@" in endpoint:
        raise MatrixError("live parity endpoint must be an explicit loopback host:port")
    candidate = endpoint if "://" in endpoint else f"ws://{endpoint}"
    try:
        parsed = urlparse(candidate)
        host = parsed.hostname
        port = parsed.port
    except ValueError as exc:
        raise MatrixError("live parity endpoint has invalid URL syntax or port") from exc
    if parsed.scheme != "ws" or parsed.fragment or host not in _LOOPBACK_HOSTS:
        raise MatrixError("live parity refuses non-loopback or non-ws endpoints")
    if port is None or port == PRODUCTION_PORT or not (1 <= port <= 65535):
        raise MatrixError("live parity requires a non-production explicit port")
    return host, port


def _masked_ws_frame(payload: bytes, opcode: int = 1) -> bytes:
    if len(payload) > 8 * 1024 * 1024:
        raise MatrixError("WebSocket frame exceeds 8 MiB frame limit")
    mask = os.urandom(4)
    size = len(payload)
    if size < 126:
        header = bytes((0x80 | opcode, 0x80 | size))
    elif size <= 0xFFFF:
        header = bytes((0x80 | opcode, 0x80 | 126)) + size.to_bytes(2, "big")
    else:
        header = bytes((0x80 | opcode, 0x80 | 127)) + size.to_bytes(8, "big")
    return header + mask + bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))


def _read_ws_message(reader: Any, sock: socket.socket, max_frame_bytes: int = 8 * 1024 * 1024) -> str:
    chunks: list[bytes] = []
    message_opcode: int | None = None
    total = 0
    while True:
        head = reader.read(2)
        if len(head) != 2:
            raise MatrixError("WebSocket closed before a complete response")
        first, second = head
        if first & 0x70:
            raise MatrixError("WebSocket extensions are not supported by parity probe")
        opcode = first & 0x0F
        final = bool(first & 0x80)
        masked = bool(second & 0x80)
        if masked:
            raise MatrixError("server WebSocket frames must not be masked")
        size = second & 0x7F
        if size == 126:
            extended = reader.read(2)
            if len(extended) != 2:
                raise MatrixError("truncated WebSocket response frame")
            size = int.from_bytes(extended, "big")
            if size < 126:
                raise MatrixError("non-canonical WebSocket response frame length")
        elif size == 127:
            extended = reader.read(8)
            if len(extended) != 8 or extended[0] & 0x80:
                raise MatrixError("invalid WebSocket response frame length")
            size = int.from_bytes(extended, "big")
            if size <= 0xFFFF:
                raise MatrixError("non-canonical WebSocket response frame length")
        if size > max_frame_bytes or total + size > max_frame_bytes:
            raise MatrixError("WebSocket response exceeds 8 MiB frame limit")
        mask = b""
        payload = reader.read(size)
        if len(payload) != size:
            raise MatrixError("truncated WebSocket response frame")
        if opcode in (0x8, 0x9, 0xA) and (not final or size > 125):
            raise MatrixError("invalid WebSocket control frame")
        if opcode == 0x8:
            raise MatrixError("WebSocket peer closed before a response")
        if opcode == 0x9:
            sock.sendall(_masked_ws_frame(payload, 0xA))
            continue
        if opcode == 0xA:
            continue
        if opcode in (0x1, 0x2):
            if message_opcode is not None:
                raise MatrixError("unexpected new WebSocket message before continuation ended")
            message_opcode = opcode
        elif opcode != 0x0 or message_opcode is None:
            raise MatrixError("invalid WebSocket response frame sequence")
        chunks.append(payload)
        total += size
        if final:
            if message_opcode != 0x1:
                raise MatrixError("parity probe requires a text WebSocket response")
            try:
                return b"".join(chunks).decode("utf-8")
            except UnicodeDecodeError as exc:
                raise MatrixError("WebSocket response is not valid UTF-8") from exc


def _message_request_id(value: Any) -> str | None:
    """Find RPC correlation IDs through the protocol's session/payload envelopes."""
    if not isinstance(value, Mapping):
        return None
    request_id = value.get("requestId")
    if isinstance(request_id, str):
        return request_id
    for field in ("payload", "message"):
        nested = _message_request_id(value.get(field))
        if nested is not None:
            return nested
    return None


_CONFIG_EVENT_METHODS = ("set_daemon_config_request", "daemon.config.reload.request")
_MAX_CONFIG_EVENTS = 4


def _config_event(value: Any) -> bool:
    """Recognize only the v0.21 uncorrelated status multicast, never a reply."""
    if not isinstance(value, Mapping) or value.get("type") != "session" or "requestId" in value:
        return False
    message = value.get("message")
    if not isinstance(message, Mapping) or message.get("type") != "status" or "requestId" in message:
        return False
    payload = message.get("payload")
    return (isinstance(payload, Mapping) and "requestId" not in payload
            and payload.get("status") == "daemon_config_changed" and isinstance(payload.get("config"), Mapping))


def _read_ws_exchange(reader: Any, sock: socket.socket, expected_id: str | None, config_events: bool,
                      *, label_events: bool = False, activity: missing.ActivityWindow | None = None) -> dict[str, Any]:
    events = []
    while True:
        text = _read_ws_message(reader, sock)
        try:
            response = json.loads(text)
        except json.JSONDecodeError:
            response = text
        message = response.get("message") if isinstance(response, Mapping) else None
        if activity is not None and isinstance(message, Mapping) and message.get("type") == "activity_log":
            try:
                activity.observe(response)
            except ValueError as exc:
                raise MatrixError("invalid or excessive missing-Agent activity") from exc
            continue
        if label_events and isinstance(message, Mapping) and message.get("type") == labels.EVENT:
            if labels.event_payload(response) is None or len(events) >= labels.MAX_EVENTS:
                raise MatrixError("invalid or excessive Workspace label events before RPC reply")
            events.append(response)
            continue
        if config_events and isinstance(message, Mapping) and message.get("type") == "status":
            if not _config_event(response):
                raise MatrixError("unexpected status before configuration RPC reply")
            if len(events) >= _MAX_CONFIG_EVENTS:
                raise MatrixError("too many configuration events before RPC reply")
            events.append(response)
            continue
        if expected_id is not None and _message_request_id(response) != expected_id:
            raise MatrixError("WebSocket response requestId did not match the request")
        record = {"direction": "response", "message": response}
        if config_events or label_events:
            record["events_before"] = events
        return record


def _encode_ws_request(request: Mapping[str, Any]) -> bytes:
    try:
        encoded = json.dumps(request, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise MatrixError("WS probe request is not JSON serializable") from exc
    if len(encoded) > 8 * 1024 * 1024:
        raise MatrixError("WS probe request exceeds 8 MiB frame limit")
    return encoded


def capture_ws_trace(
    endpoint: str, requests: Sequence[Mapping[str, Any]], timeout: float = 5.0, *, isolated: bool = False,
    recorder: project.Recorder | timeline.Recorder | workspace.Recorder | labels.Recorder | None = None,
) -> list[dict[str, Any]]:
    """Capture one reply per request, retaining reviewed, bounded pre-reply events."""
    if not requests or any(not isinstance(item, Mapping) for item in requests):
        raise MatrixError("WS probe input must be a non-empty JSON array of objects")
    if timeout <= 0 or timeout > 60:
        raise MatrixError("WS probe timeout must be between 0 and 60 seconds")
    label_probe = (isolated and isinstance(recorder, labels.Recorder)
                   and requests[0].get("type") == "hello" and labels.reviewed(requests[1:]))
    missing_probe = isolated and requests[0].get("type") == "hello" and missing.reviewed(requests[1:])
    host_probe = isolated and requests[0].get("type") == "hello" and hosts.reviewed(requests[1:])
    isolated_hello = isolated and requests[0].get("type") == "hello"
    terminal_suite = terminals.reviewed(requests[1:]) if isolated_hello else None
    script_probe = isolated_hello and scripts.reviewed(requests[1:])
    usage_probe = isolated_hello and usage.reviewed(requests[1:])
    if terminal_suite or script_probe or usage_probe:
        auth = requests[0].get("auth")
        credential = auth.get("token") if isinstance(auth, Mapping) else None
        if (not isinstance(credential, str) or not credential or _json_dump(requests[0]) != _json_dump(
                _probe_hello(credential, owned=terminal_suite == terminals.OWNED))):
            suite = "usage" if usage_probe else "script" if script_probe else "terminal"
            raise MatrixError(f"{suite} probe hello does not match the reviewed capabilities")
    encoded_requests: list[bytes] = []
    for request in requests:
        message = request.get("message", request)
        if not usage_probe and (usage.reserved(request.get("type"))
                or isinstance(message, Mapping) and usage.reserved(message.get("type"))):
            raise MatrixError("usage probes require the complete isolated no-source vector")
        if not script_probe and (scripts.reserved(request.get("type"))
                or isinstance(message, Mapping) and scripts.reserved(message.get("type"))):
            raise MatrixError("script probes require the complete isolated read-only vector")
        if not terminal_suite and (terminals.reserved(request.get("type"))
                or isinstance(message, Mapping) and terminals.reserved(message.get("type"))):
            raise MatrixError("terminal probes require the complete isolated read-only vector")
        if isinstance(message, Mapping) and hosts.reserved(message.get("type")) and not host_probe:
            raise MatrixError("Host probes require the isolated empty directory vector")
        if isinstance(message, Mapping) and message.get("type") in missing.RESERVED and not missing_probe:
            raise MatrixError("Agent controls require an isolated daemon and complete reviewed vector")
        if isinstance(message, Mapping) and message.get("type") in labels.METHODS and not label_probe:
            raise MatrixError("Workspace label probes require an isolated daemon and complete reviewed vector")
        if isinstance(message, Mapping) and not isolated and (
                message.get("type") in ("project.add.request", "write_project_config_request")
                or message.get("repoRoot") == project.ROOT):
            raise MatrixError("project mutation probes require an isolated daemon")
        if (isinstance(message, Mapping) and workspace.reserved(message)
                and not (isolated and isinstance(recorder, workspace.Recorder))):
            raise MatrixError("Workspace queries require an isolated daemon")
        if isinstance(message, Mapping) and not isolated and message.get("type") in (directory.LIST, directory.HISTORY):
            raise MatrixError("directory queries require an isolated daemon")
        if isinstance(message, Mapping) and message.get("agentId") == timeline.AGENT and not isinstance(recorder, timeline.Recorder):
            raise MatrixError("seeded history requires an isolated Timeline probe")
        encoded_requests.append(_encode_ws_request(request))
    host, port = validate_endpoint(endpoint)
    parsed = urlparse(endpoint if "://" in endpoint else f"ws://{endpoint}")
    target = parsed.path or "/"
    if parsed.query:
        target += "?" + parsed.query
    if any(char in target for char in "\r\n "):
        raise MatrixError("WS endpoint path contains invalid request-target characters")
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    records: list[dict[str, Any]] = []
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall((
                f"GET {target} HTTP/1.1\r\nHost: {parsed.netloc}\r\n"
                "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
            ).encode("ascii"))
            reader = sock.makefile("rb")
            try:
                status = reader.readline(4096).decode("ascii", "replace").strip()
                headers: dict[str, str] = {}
                header_bytes = len(status)
                while True:
                    line = reader.readline(4096)
                    header_bytes += len(line)
                    if header_bytes > 16 * 1024 or not line:
                        raise MatrixError("invalid or oversized WebSocket handshake response")
                    if line in (b"\r\n", b"\n"):
                        break
                    name, separator, value = line.decode("latin-1").partition(":")
                    if separator:
                        headers[name.strip().lower()] = value.strip()
                expected_accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()).decode("ascii")
                connection_tokens = {item.strip().lower() for item in headers.get("connection", "").split(",")}
                if (not status.startswith("HTTP/1.1 101 ") or headers.get("sec-websocket-accept") != expected_accept
                        or headers.get("upgrade", "").lower() != "websocket" or "upgrade" not in connection_tokens):
                    raise MatrixError("WebSocket server rejected or failed the RFC6455 handshake")
                for request, encoded in zip(requests, encoded_requests, strict=True):
                    if recorder and not isinstance(recorder, workspace.Recorder):
                        # Timeline and label cursors bind only to the current peer's prior reply.
                        try:
                            encoded = _encode_ws_request(recorder.bind(request))
                        except ValueError as exc:
                            raise MatrixError("cannot bind isolated request") from exc
                    sock.sendall(_masked_ws_frame(encoded))
                    records.append({"direction": "request", "message": request})
                    message = request.get("message")
                    config_events = (isolated and isinstance(message, Mapping)
                                     and message.get("type") in _CONFIG_EVENT_METHODS)
                    request_id = _message_request_id(request)
                    activity = (missing.ActivityWindow(request_id) if missing_probe and (
                        request_id in missing.BEFORE or request_id in missing.BARRIERS) else None)
                    response = _read_ws_exchange(reader, sock, request_id, config_events,
                                                 label_events=label_probe and message is not None, activity=activity)
                    if missing_probe and message is not None:
                        try:
                            missing.check_control(message, response)
                        except ValueError as exc:
                            raise MatrixError("missing-Agent control failed; stopping isolated probe") from exc
                    if activity:
                        activity.attach(records, response)
                    if recorder:
                        try:
                            response = recorder.observe(message.get("type") if message else None, response)
                        except (ValueError, OSError) as exc:
                            raise MatrixError("invalid file or unreviewed response in isolated probe") from exc
                    records.append(response)
            finally:
                reader.close()
    except (OSError, UnicodeError) as exc:
        raise MatrixError(f"WS probe failed: {type(exc).__name__}") from exc
    return [_redact_trace_value(record) for record in records]


def _validate_rpc_vector(requests: Sequence[Mapping[str, Any]], timeout: float) -> None:
    if not isinstance(requests, (list, tuple)) or not requests or not 0 < timeout <= 60:
        raise MatrixError("isolated probe requires requests and a timeout in (0, 60]")
    if (project.reviewed(requests) or timeline.reviewed(requests) or directory.reviewed(requests)
            or workspace.reviewed(requests) or labels.reviewed(requests) or missing.reviewed(requests)
            or hosts.reviewed(requests) or terminals.reviewed(requests) or scripts.reviewed(requests)
            or usage.reviewed(requests)):
        return  # Exact vector, including all paths, configs, revision types and IDs.
    ids: set[str] = set()
    for request in requests:
        message = request.get("message") if isinstance(request, Mapping) else None
        if not isinstance(message, Mapping) or request.get("type") != "session":
            raise MatrixError("isolated probe requires session-wrapped RPCs")
        if not isinstance(message.get("type"), str) or not message["type"]:
            raise MatrixError("isolated probe requires an RPC method")
        request_id = message.get("requestId")
        if not isinstance(request_id, str) or not request_id or request_id in ids:
            raise MatrixError("isolated probe requires unique non-empty requestIds")
        ids.add(request_id)
        method = message["type"]
        if usage.reserved(method):
            raise MatrixError("isolated usage requires the complete reviewed no-source vector")
        if scripts.reserved(method):
            raise MatrixError("isolated scripts require the complete reviewed read-only vector")
        if terminals.reserved(method):
            raise MatrixError("isolated terminals require the complete reviewed read-only vector")
        if hosts.reserved(method):
            raise MatrixError("isolated Hosts require the complete reviewed empty directory vector")
        if method in missing.RESERVED:
            raise MatrixError("isolated Agent controls require the complete reviewed missing-Agent vector")
        if method in labels.METHODS:
            raise MatrixError("isolated labels require the complete reviewed label vector")
        if workspace.reserved(message):
            raise MatrixError("isolated Workspace requires the complete reviewed Workspace vector")
        if method in (directory.LIST, directory.HISTORY):
            raise MatrixError("isolated directory requires the complete reviewed directory vector")
        if message.get("agentId") == timeline.AGENT:
            raise MatrixError("isolated history requires the complete reviewed Timeline vector")
        if method == "project.add.request" or message.get("cwd") == project.ROOT or message.get("repoRoot") == project.ROOT:
            raise MatrixError("isolated project registration requires the complete reviewed project vector")
        if method == "set_daemon_config_request":
            patch = message.get("config")
            if (not isinstance(patch, Mapping) or set(patch) != {"autoArchiveAfterMerge"}
                    or not isinstance(patch["autoArchiveAfterMerge"], bool)):
                raise MatrixError("isolated config patch must only toggle autoArchiveAfterMerge")
        if method in ("read_project_config_request", "write_project_config_request"):
            if message.get("repoRoot") != "rp5l-absent":
                raise MatrixError("isolated project config probe requires the synthetic relative root")
            if method == "write_project_config_request" and (
                    message.get("config") != {} or message.get("expectedRevision", ...) is not None):
                raise MatrixError("isolated project config write requires an empty config and null revision")
        try:
            json.dumps(request, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except (TypeError, ValueError, UnicodeError) as exc:
            raise MatrixError("isolated probe request is not JSON serializable") from exc


def _wait_for_daemon(process: subprocess.Popen[bytes], root: Path, home: Path, kind: str) -> tuple[str, int]:
    # Rust atomically replaces its PID metadata after binding. The initial
    # document has listen=null and is NOT a readiness signal.
    ready_path = home / "paseo.pid" if kind == "Rust" else root / "ready.json"
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline and process.poll() is None:
        if (root / "failure.json").exists():
            raise MatrixError(f"isolated {kind} daemon failed before readiness")
        if ready_path.is_file():
            ready = _load_json(ready_path)
            if not isinstance(ready, Mapping):
                raise MatrixError(f"invalid isolated {kind} readiness document")
            pid = ready.get("pid")
            if kind == "Rust":
                if pid != process.pid:
                    raise MatrixError("isolated Rust PID did not match the child")
                endpoint = ready.get("listen") if ready.get("serverId") else None
            else:
                # The host queue may launch Node through a waiting parent.
                if type(pid) is not int or not 0 < pid < 2**31 or os.getpgid(pid) != process.pid:
                    raise MatrixError("isolated Node PID did not match the probe process group")
                endpoint = ready.get("address")
            if endpoint is not None:
                if not isinstance(endpoint, str) or not re.fullmatch(r"127\.0\.0\.1:\d{1,5}", endpoint):
                    raise MatrixError(f"invalid isolated {kind} listen address")
                validate_endpoint(endpoint)
                return endpoint, pid
        time.sleep(0.05)
    raise MatrixError(f"isolated {kind} daemon exited or readiness timed out")


def _probe_hello(credential: str, *, background: bool = False, owned: bool = False) -> dict[str, Any]:
    capabilities = terminals.CAPABILITIES if owned else directory.CAPABILITIES if background else None
    return {
        "type": "hello", "clientId": "rp5l-probe", "clientType": "cli",
        **({"capabilities": dict(capabilities)} if capabilities else {}),
        "protocolVersion": 1, "auth": {"kind": "localCredential", "token": credential},
    }


@contextmanager
def _isolated_daemon(
    kind: str, root: Path, home: Path, command: list[str], *, restart: bool = False,
) -> Iterator[tuple[str, dict[str, str], int]]:
    for dirname in ("home", "project", "config", "cache", "data", "state", "tmp"):
        directory = root / dirname
        if not restart:
            directory.mkdir(mode=0o700)
        elif directory.is_symlink() or not directory.is_dir():
            raise MatrixError("missing isolated directory during restart")
    if restart and kind == "Node":
        # The previous child has exited. The next worker uses exclusive creation.
        (root / "ready.json").unlink()
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(root / "home"),
        "PASEO_HOME": str(home),
        "XDG_CONFIG_HOME": str(root / "config"),
        "XDG_CACHE_HOME": str(root / "cache"),
        "XDG_DATA_HOME": str(root / "data"),
        "XDG_STATE_HOME": str(root / "state"),
        "TMPDIR": str(root / "tmp"),
        "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "TZ": "UTC",
        "NO_COLOR": "1", "PASEO_PARITY_ROOT": str(root),
    }
    process: subprocess.Popen[bytes] | None = None
    try:
        process = subprocess.Popen(
            command, cwd=root / "project", env=env, start_new_session=kind == "Node",
            stdin=subprocess.PIPE if kind == "Node" else subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        endpoint, pid = _wait_for_daemon(process, root, home, kind)
        credential_path = home / "local-credential"
        if credential_path.is_symlink() or not credential_path.is_file() or credential_path.stat().st_mode & 0o077:
            raise MatrixError(f"isolated {kind} credential is absent or has unsafe permissions")
        yield endpoint, env, pid
    except (OSError, UnicodeError) as exc:
        raise MatrixError(f"isolated {kind} probe failed: {type(exc).__name__}") from exc
    finally:
        if process is not None:
            if process.stdin is not None:
                # EOF reaches the worker through the queue. Let the launcher
                # reap it and propagate its exit status before releasing the slot.
                process.stdin.close()
            elif process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                if kind == "Node":
                    with suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                else:
                    process.kill()
                process.wait()
            if process.returncode and sys.exc_info()[0] is None:
                raise MatrixError(f"isolated {kind} daemon did not shut down cleanly")


def _capture_daemon(
    kind: str, root: Path, home: Path, command: list[str],
    requests: Sequence[Mapping[str, Any]], timeout: float,
) -> dict[str, Any]:
    phases = [requests]
    trace: dict[str, Any] = {"records": [], "responses_per_request": 1, "rpc_requests": len(requests)}
    terminal_suite = terminals.reviewed(requests)
    if terminal_suite:
        trace[terminals.MARKERS[terminal_suite]] = terminals.VECTORS[terminal_suite]
    if usage.reviewed(requests):
        trace["usage_vector"] = usage.VECTOR
        if kind == "Node":
            command = [*command, "--empty-usage"]
    if hosts.reviewed(requests):
        trace["host_vector"] = hosts.VECTOR
    if missing.reviewed(requests):
        trace["agent_missing_vector"] = missing.VECTOR
    vector = project.reviewed(requests)
    recorder = project.Recorder(root) if vector else None
    listing = directory.reviewed(requests)
    if listing:
        try:
            directory.prepare(root, home, kind)
        except (ValueError, OSError) as exc:
            raise MatrixError("could not prepare isolated directory") from exc
        trace["directory_seed"] = directory.evidence()
        if listing == directory.CAPABLE:
            trace["client_capabilities"] = dict(directory.CAPABILITIES)
    if labels.reviewed(requests):
        try:
            labels.prepare(root, home, kind)
        except (ValueError, OSError) as exc:
            raise MatrixError("could not prepare isolated Workspace labels") from exc
        trace["label_seed"] = labels.evidence()
        recorder = labels.Recorder(home)
        trace["label_disk"] = recorder.disk
    script_config = None
    if scripts.reviewed(requests):
        try:
            script_config = scripts.prepare(root, home, kind)
        except (ValueError, OSError) as exc:
            raise MatrixError("could not prepare isolated script registry") from exc
        trace["script_seed"] = scripts.seed()
    if workspace.reviewed(requests):
        try:
            workspace.prepare(root, home, kind)
        except (ValueError, OSError) as exc:
            raise MatrixError("could not prepare isolated Workspace registry") from exc
        trace["workspace_seed"] = workspace.evidence()
        recorder = workspace.Recorder(root)
    if timeline.reviewed(requests):
        try:
            timeline.prepare(root, home, kind)
        except (ValueError, OSError) as exc:
            raise MatrixError("could not prepare isolated Timeline history") from exc
        if kind == "Node":
            command = [*command, "--seed-timeline"]
        trace["timeline_seed"] = timeline.evidence()
        recorder = timeline.Recorder()
    if vector == "project":
        split = project.restart_index(requests)
        phases = [requests[:split], requests[split:]]
        trace["restart_before"] = project.RESTART_BEFORE
    for index, phase in enumerate(phases):
        with _isolated_daemon(kind, root, home, command, restart=index > 0) as (endpoint, _, _pid):
            credential = (home / "local-credential").read_text(encoding="utf-8").strip()
            if not credential:
                raise MatrixError(f"isolated {kind} credential is empty")
            if recorder and vector == "project-edit":
                try:
                    trace["seed_file"] = recorder.seed()
                except (ValueError, OSError) as exc:
                    raise MatrixError("could not verify isolated project seed") from exc
            hello = _probe_hello(credential, background=listing == directory.CAPABLE,
                                 owned=terminal_suite == terminals.OWNED)
            records = capture_ws_trace(f"ws://{endpoint}/ws", [hello, *phase], timeout,
                                       isolated=True, recorder=recorder)
            if credential in _json_dump(records):
                raise MatrixError(f"isolated {kind} response echoed a credential")
            if ("directory_seed" in trace or "label_seed" in trace or script_config) and str(root) in _json_dump(records):
                raise MatrixError(f"isolated {kind} directory echoed a temporary path")
            if terminal_suite:
                try:
                    terminals.check(records, kind.lower(), terminal_suite, live=True)
                except (KeyError, TypeError, ValueError) as exc:
                    raise MatrixError(f"invalid {kind} empty terminal evidence") from exc
            if "host_vector" in trace:
                try:
                    hosts.check(records, kind.lower(), live=True)
                except (KeyError, TypeError, ValueError) as exc:
                    raise MatrixError(f"invalid {kind} empty host directory evidence") from exc
            if script_config:
                try:
                    scripts.check(records, kind.lower(), live=True)
                except (KeyError, TypeError, ValueError) as exc:
                    raise MatrixError(f"invalid {kind} script snapshot") from exc
            trace["records"].extend(records)
    if "usage_vector" in trace:
        try:
            if kind == "Node":
                usage.check_journal((root / "usage-methods").read_text().splitlines(), [q["message"] for q in requests])
            usage.check(trace["records"], kind.lower(), live=True)
        except (KeyError, TypeError, ValueError, OSError) as exc:
            raise MatrixError(f"invalid {kind} no-source usage evidence") from exc
    if script_config and _sha256(script_config) != trace["script_seed"]["config_sha256"]:
        raise MatrixError("isolated script config changed")
    return {**trace, "complete": True}


def _node_command(upstream: Path, root: Path) -> list[str]:
    node = shutil.which("node")
    if node is None:
        raise MatrixError("Node runtime is unavailable for isolated upstream probe")
    upstream = upstream.resolve()
    server_manifest = _load_json(upstream / "server" / "package.json")
    if not isinstance(server_manifest, Mapping) or server_manifest.get("version") != UPSTREAM_VERSION:
        raise MatrixError("Node probe requires the pinned upstream v0.21.0 server package")
    worker = Path(__file__).resolve().with_name("node_daemon_worker.mjs")
    if not worker.is_file():
        raise MatrixError("isolated Node probe worker is missing")
    return [node, str(worker), str(upstream), str(root / "node-home"), str(root / "ready.json"), str(root / "failure.json")]


@contextmanager
def _probe_root(peer: str, requests: Sequence[Mapping[str, Any]]) -> Iterator[Path]:
    # Agent directory search includes cwd. A 't' in the old ...node-<random>/project
    # suffix could complete the n-o-t-e subsequence even for the unrelated Bravo row.
    listing = directory.reviewed(requests)
    prefix = "paseo-parity-dir-" if listing else f"paseo-parity-{peer}-"
    for _ in range(8):
        with tempfile.TemporaryDirectory(prefix=prefix) as temporary:
            root = Path(temporary)
            if listing and re.search(r"n.*o.*t.*e", str(root / "project").lower()):
                continue  # Reject only path names, before any fixture or process exists.
            yield root
            return
    raise MatrixError("temporary root collides with directory search; choose a neutral TMPDIR")


def capture_node_trace(upstream: Path, requests: Sequence[Mapping[str, Any]], timeout: float = 5.0) -> dict[str, Any]:
    """Run one authorized request vector against the real v0.21 test daemon in an isolated child."""
    _validate_rpc_vector(requests, timeout)
    with _probe_root("node", requests) as root:
        command = _node_command(upstream, root)
        trace = _capture_daemon("Node", root, root / "node-home" / ".paseo", command, requests, timeout)
        trace["source"] = "isolated-upstream-node-v0.21.0"
        if _SEEDED_SUITES.keys() & trace.keys():
            _check_rpc_capture(trace, requests, "node")
        return trace


def _verify_rust_build(binary: Path, cargo_messages: Path, root: Path, *, cli: bool = False) -> str:
    """Require the successful current-worktree Cargo stream, not just a shared target filename."""
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise MatrixError("Rust executable is missing or not executable")
    crate = root / "crates" / ("paseo-cli" if cli else "paseo-daemon")
    target_name = "rust-paseo" if cli else "paseo-daemon"
    source_paths = ["Cargo.toml", "Cargo.lock", ".cargo", "crates", "vendor"]
    try:
        def git(*args: str) -> str:
            return subprocess.run(
                ["git", "-C", str(root), *args], capture_output=True, text=True,
                timeout=10, check=True,
            ).stdout

        revision = git("rev-parse", "HEAD").strip()
        if not re.fullmatch(r"[0-9a-f]{40}", revision) or git("status", "--porcelain", "--", *source_paths):
            raise MatrixError("Rust source must be clean before recording worktree evidence")
        finished = cargo_messages.stat().st_mtime_ns
        if binary.stat().st_mtime_ns > finished:
            raise MatrixError("Rust executable is newer than the Cargo build record")
        if any((root / name).stat().st_mtime_ns > finished
               for name in git("ls-files", "-z", "--", *source_paths).split("\0") if name):
            raise MatrixError("Rust source is newer than the Cargo build record")
        found = False
        with cargo_messages.open(encoding="utf-8") as stream:
            last = None
            for line in stream:
                if last and last.get("reason") == "build-finished":
                    raise MatrixError("expected a single Cargo build stream")
                last = json.loads(line)
                if not isinstance(last, Mapping):
                    raise MatrixError("invalid Cargo build record")
                if last.get("reason") != "compiler-artifact" or last.get("executable") != str(binary):
                    continue
                target = last.get("target")
                found = (
                    isinstance(target, Mapping) and target.get("kind") == ["bin"]
                    and target.get("name") == target_name
                    and target.get("src_path") == str(crate / "src" / "main.rs")
                    and last.get("manifest_path") == str(crate / "Cargo.toml")
                )
            if not found or not last or last.get("reason") != "build-finished" or last.get("success") is not True:
                raise MatrixError(f"no successful current-worktree {target_name} artifact in Cargo build record")
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        raise MatrixError("could not verify Rust worktree or Cargo build record") from exc
    return revision


def capture_rust_trace(
    binary: Path, cargo_messages: Path, requests: Sequence[Mapping[str, Any]], timeout: float = 5.0,
    rust_root: Path | None = None,
) -> dict[str, Any]:
    """Pin the verified shared Cargo executable before launching an isolated child."""
    _validate_rpc_vector(requests, timeout)
    binary = binary.resolve()
    root_path = (rust_root or _default_rust_root()).resolve()
    revision = _verify_rust_build(binary, cargo_messages, root_path)
    digest = _sha256(binary)
    with _probe_root("rust", requests) as root:
        home = root / "rust-home"
        pinned = root / "paseo-daemon"
        try:
            shutil.copy(binary, pinned)
            if _sha256(pinned) != digest or binary.stat().st_mtime_ns > cargo_messages.stat().st_mtime_ns:
                raise MatrixError("Rust daemon executable changed before live trace capture")
        except OSError as exc:
            raise MatrixError("could not pin Rust daemon executable") from exc
        command = [str(pinned), "--home", str(home), "--listen", "127.0.0.1:0"]
        trace = _capture_daemon("Rust", root, home, command, requests, timeout)
        if _sha256(pinned) != digest or _sha256(binary) != digest:
            raise MatrixError("Rust daemon executable changed during live trace capture")
        trace.update(
            source="isolated-rust-worktree-daemon", source_revision=revision, binary_sha256=digest,
            build_command="cargo build --locked -p paseo-daemon --bin paseo-daemon --message-format=json",
        )
        if _SEEDED_SUITES.keys() & trace.keys():
            _check_rpc_capture(trace, requests, "rust")
        return trace


def _load_json(path: Path) -> Any:
    try:
        return json.loads(_read_text(path))
    except json.JSONDecodeError as exc:
        raise MatrixError(f"invalid JSON: {path}") from exc


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    temporary.write_text(_json_dump(value), encoding="utf-8")
    os.replace(temporary, path)


def _default_rust_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _command_snapshot(args: argparse.Namespace) -> int:
    contracts = discover_upstream(Path(args.upstream), cli_timeout=args.cli_timeout, cli_time_budget=args.cli_time_budget)
    _write_json(Path(args.output), contracts)
    print(_json_dump({"output": str(args.output), "interfaces": len(contracts["ws"]["interfaces"]), "cli_pages": contracts["cli"].get("page_count", 0), "errors": len(contracts["errors"])}), end="")
    return 0


def _saved_rust_help(path: Path) -> tuple[Mapping[str, Any], dict[str, str]]:
    """Load the original capture envelope, not an arbitrary list of command names."""
    saved = _load_json(path)
    if not isinstance(saved, Mapping) or saved.get("schema_version") != SCHEMA_VERSION:
        raise MatrixError("unknown Rust CLI help capture schema")
    help_pages = saved.get("help_pages")
    revision = saved.get("source_revision")
    if (not isinstance(help_pages, Mapping) or not isinstance(revision, str)
            or not re.fullmatch(r"[0-9a-f]{40}", revision)
            or not re.fullmatch(r"[0-9a-f]{64}", str(help_pages.get("binary_sha256")))
            or str(saved.get("build_result")).split(";")[0] != "success"):
        raise MatrixError("invalid Rust CLI help build evidence")
    pages = help_pages.get("pages")
    if (not isinstance(pages, list) or not pages or help_pages.get("page_count") != len(pages)
            or help_pages.get("available") is not True or help_pages.get("failures") != []):
        raise MatrixError("incomplete Rust CLI help capture")
    seen: set[tuple[str, ...]] = set()
    for page in pages:
        if (not isinstance(page, Mapping) or not isinstance(page.get("path"), list)
                or not all(isinstance(p, str) for p in page["path"]) or tuple(page["path"]) in seen
                or not isinstance(page.get("usage"), str) or not page["usage"].startswith("Usage:")
                or not isinstance(page.get("commands"), list) or not isinstance(page.get("options"), list)
                or not re.fullmatch(r"[0-9a-f]{64}", str(page.get("raw_sha256")))):
            raise MatrixError("invalid or duplicate Rust CLI help page")
        for command in page["commands"]:
            if not isinstance(command, Mapping) or not isinstance(command.get("name"), str):
                raise MatrixError("invalid Rust CLI help command")
        for option in page["options"]:
            if (not isinstance(option, Mapping) or not isinstance(option.get("id"), str)
                    or not isinstance(option.get("spellings"), list)
                    or not all(isinstance(name, str) for name in option["spellings"])):
                raise MatrixError("invalid Rust CLI help option")
        seen.add(tuple(page["path"]))
    if () not in seen:
        raise MatrixError("missing Rust CLI root help page")
    return help_pages, {"source": "saved", "source_revision": revision, "binary_sha256": help_pages["binary_sha256"]}


def _comparison_rust(args: argparse.Namespace) -> dict[str, Any]:
    rust = extract_rust_contract(Path(args.rust_root))
    if args.rust_cli:
        capture = discover_rust_cli(Path(args.rust_cli), timeout=args.cli_timeout, max_seconds=args.cli_time_budget)
        rust["cli"]["help_pages"] = capture
        rust["cli"]["help_evidence"] = {"source": "live", "binary_sha256": capture.get("binary_sha256")}
    elif args.rust_cli_help:
        rust["cli"]["help_pages"], rust["cli"]["help_evidence"] = _saved_rust_help(args.rust_cli_help)
    return rust


def _command_compare(args: argparse.Namespace) -> int:
    contracts = _load_json(Path(args.contracts))
    rust = _comparison_rust(args)
    report = compare_contracts(contracts, rust, args.allow)
    _write_json(Path(args.report), report)
    print(_json_dump({"report": str(args.report), "status": report["status"], "summary": report["summary"], "repairs": len(report["repairs"])}), end="")
    return 0


def _command_check(args: argparse.Namespace) -> int:
    contracts = _load_json(Path(args.contracts))
    report = compare_contracts(contracts, _comparison_rust(args), args.allow)
    _write_json(Path(args.report), report)
    print(_json_dump(report["summary"]), end="")
    return 0 if report["status"] == "pass" else 1


def _read_trace(path: Path) -> list[Mapping[str, Any]]:
    value = _load_json(path)
    if isinstance(value, Mapping):
        if value.get("complete", True) is not True:
            raise MatrixError("cannot compare an incomplete trace")
        records = value.get("records")
        if _SEEDED_SUITES.keys() & value.keys():
            suite = next(name for key, name in _SEEDED_SUITES.items() if key in value)
            requests = _load_json(Path(__file__).resolve().parent / "requests" / f"{suite}.json")
            side = "rust" if value.get("source") == "isolated-rust-worktree-daemon" else "node"
            _check_rpc_capture(value, requests, side)
        elif "rpc_requests" in value:
            count = value["rpc_requests"]
            if (type(count) is not int or count < 1 or not isinstance(records, list)
                    or len(records) != 2 * (count + 1)):
                raise MatrixError("trace does not contain the declared hello and RPC exchanges")
    else:
        records = value
    if not isinstance(records, list) or not records or not all(isinstance(item, Mapping) for item in records):
        raise MatrixError("trace must contain a non-empty array of records")
    if (isinstance(value, Mapping) and "workspace_seed" not in value
            and any(isinstance(envelope := record.get("message"), Mapping)
                    and isinstance(request := envelope.get("message"), Mapping) and workspace.reserved(request)
                    for record in records if record.get("direction") == "request")):
        raise MatrixError("missing Workspace seed evidence")
    if (not isinstance(value, Mapping) or "label_seed" not in value) and any(
            isinstance(envelope := record.get("message"), Mapping)
            and isinstance(request := envelope.get("message"), Mapping) and request.get("type") in labels.METHODS
            for record in records if record.get("direction") == "request"):
        raise MatrixError("missing label seed evidence")
    if (not isinstance(value, Mapping) or not set(terminals.MARKERS.values()).intersection(value)) and any(
            isinstance(envelope := record.get("message"), Mapping)
            and isinstance(request := envelope.get("message", envelope), Mapping) and terminals.reserved(request.get("type"))
            for record in records if record.get("direction") == "request"):
        raise MatrixError("missing terminal vector evidence")
    if (not isinstance(value, Mapping) or "usage_vector" not in value) and any(
            isinstance(envelope := record.get("message"), Mapping)
            and isinstance(request := envelope.get("message", envelope), Mapping) and usage.reserved(request.get("type"))
            for record in records if record.get("direction") == "request"):
        raise MatrixError("missing usage vector evidence")
    if (not isinstance(value, Mapping) or "script_seed" not in value) and any(
            isinstance(envelope := record.get("message"), Mapping)
            and isinstance(request := envelope.get("message", envelope), Mapping) and scripts.reserved(request.get("type"))
            for record in records if record.get("direction") == "request"):
        raise MatrixError("missing script seed evidence")
    if (not isinstance(value, Mapping) or "host_vector" not in value) and any(
            isinstance(envelope := record.get("message"), Mapping)
            and isinstance(request := envelope.get("message", envelope), Mapping) and hosts.reserved(request.get("type"))
            for record in records if record.get("direction") == "request"):
        raise MatrixError("missing Host vector evidence")
    if (not isinstance(value, Mapping) or "agent_missing_vector" not in value) and any(
            isinstance(envelope := record.get("message"), Mapping)
            and isinstance(request := envelope.get("message"), Mapping) and request.get("type") in missing.RESERVED
            for record in records if record.get("direction") == "request"):
        raise MatrixError("missing Agent control vector evidence")
    return records


# ---------------------------------------------------------------------------
# Per-vector RPC behavior evidence, separate from the static contract matrix


def _check_rpc_capture(trace: Any, requests: Sequence[Mapping[str, Any]], side: str, *,
                       directory_records: Sequence[Mapping[str, Any]] | None = None) -> dict[str, workspace.Slot] | None:
    """Validate a complete, ordered, one-reply-per-request session against the reviewed inputs."""
    source = {"node": f"isolated-upstream-node-v{UPSTREAM_VERSION}", "rust": "isolated-rust-worktree-daemon"}[side]
    if (not isinstance(trace, Mapping) or trace.get("source") != source or trace.get("complete") is not True
            or type(trace.get("responses_per_request")) is not int or trace["responses_per_request"] != 1
            or type(trace.get("rpc_requests")) is not int or trace["rpc_requests"] != len(requests)):
        raise MatrixError(f"invalid {side} trace source or completeness metadata")
    if side == "rust" and (not isinstance(trace.get("source_revision"), str)
                           or not re.fullmatch(r"[0-9a-f]{40}", trace["source_revision"])
                           or not isinstance(trace.get("binary_sha256"), str)
                           or not re.fullmatch(r"[0-9a-f]{64}", trace["binary_sha256"])):
        raise MatrixError("missing Rust trace build evidence")
    records = trace.get("records")
    lifecycle = project.reviewed(requests)
    history = timeline.reviewed(requests)
    listing = directory.reviewed(requests)
    registry = workspace.reviewed(requests)
    label_suite = labels.reviewed(requests)
    agent_suite = missing.reviewed(requests)
    host_suite = hosts.reviewed(requests)
    usage_suite = usage.reviewed(requests)
    if usage_suite:
        if trace.get("usage_vector") != usage.VECTOR:
            raise MatrixError(f"invalid {side} usage vector")
    elif "usage_vector" in trace or any(usage.reserved(req["message"]["type"]) for req in requests):
        raise MatrixError(f"unexpected {side} usage evidence")
    script_suite = scripts.reviewed(requests)
    if script_suite:
        if _json_dump(trace.get("script_seed")) != _json_dump(scripts.seed()):
            raise MatrixError(f"invalid {side} script seed")
    elif "script_seed" in trace or any(scripts.reserved(req["message"]["type"]) for req in requests):
        raise MatrixError(f"unexpected {side} script evidence")
    terminal_suite = terminals.reviewed(requests)
    markers = {key: trace[key] for key in terminals.MARKERS.values() if key in trace}
    if terminal_suite:
        if markers != {terminals.MARKERS[terminal_suite]: terminals.VECTORS[terminal_suite]}:
            raise MatrixError(f"invalid {side} terminal vector")
    elif markers or any(terminals.reserved(req["message"]["type"]) for req in requests):
        raise MatrixError(f"unexpected {side} terminal evidence")
    if host_suite:
        if trace.get("host_vector") != hosts.VECTOR:
            raise MatrixError(f"invalid {side} Host vector")
    elif "host_vector" in trace or any(hosts.reserved(req["message"]["type"]) for req in requests):
        raise MatrixError(f"unexpected {side} Host evidence")
    if agent_suite:
        if trace.get("agent_missing_vector") != missing.VECTOR:
            raise MatrixError(f"invalid {side} missing-Agent vector")
    elif "agent_missing_vector" in trace:
        raise MatrixError(f"unexpected {side} missing-Agent marker")
    if label_suite:
        if _json_dump(trace.get("label_seed")) != _json_dump(labels.evidence()):
            raise MatrixError(f"invalid {side} label seed evidence")
    elif "label_seed" in trace or "label_disk" in trace:
        raise MatrixError(f"unexpected {side} label evidence")
    if registry:
        if _json_dump(trace.get("workspace_seed")) != _json_dump(workspace.evidence()):
            raise MatrixError(f"invalid {side} Workspace seed evidence")
    elif "workspace_seed" in trace:
        raise MatrixError(f"unexpected {side} Workspace seed")
    if listing:
        if _json_dump(trace.get("directory_seed")) != _json_dump(directory.evidence()):
            raise MatrixError(f"invalid {side} directory seed evidence")
    elif "directory_seed" in trace:
        raise MatrixError(f"unexpected {side} directory seed")
    if history:
        if _json_dump(trace.get("timeline_seed")) != _json_dump(timeline.evidence()):
            raise MatrixError(f"invalid {side} Timeline seed evidence")
    elif "timeline_seed" in trace:
        raise MatrixError(f"unexpected {side} Timeline seed")
    if listing == directory.CAPABLE:
        if _json_dump(trace.get("client_capabilities")) != _json_dump(directory.CAPABILITIES):
            raise MatrixError(f"invalid {side} directory capabilities")
    elif "client_capabilities" in trace:
        raise MatrixError(f"unexpected {side} directory capabilities")
    exchanges = [_probe_hello("<redacted>", background=listing == directory.CAPABLE,
                              owned=terminal_suite == terminals.OWNED), *requests]
    if lifecycle == "project-edit":
        if _json_dump(trace.get("seed_file")) != _json_dump(project.SEED_FILE):
            raise MatrixError(f"invalid {side} project seed evidence")
    elif "seed_file" in trace:
        raise MatrixError(f"unexpected {side} project seed")
    if lifecycle == "project":
        if trace.get("restart_before") != project.RESTART_BEFORE:
            raise MatrixError(f"missing {side} project restart boundary")
        exchanges.insert(project.restart_index(requests) + 1, _probe_hello("<redacted>"))
    elif "restart_before" in trace:
        raise MatrixError(f"unexpected {side} restart boundary")
    if not isinstance(records, list) or len(records) != 2 * len(exchanges):
        raise MatrixError(f"incorrect {side} trace record count")
    for index, expected in enumerate(exchanges):
        sent, received = records[2 * index:2 * index + 2]
        if _json_dump(sent) != _json_dump({"direction": "request", "message": expected}):
            raise MatrixError(f"{side} request {index} differs from the reviewed vector")
        if not isinstance(received, Mapping) or received.get("direction") != "response":
            raise MatrixError(f"missing {side} response {index}")
        session = received.get("message")
        if not isinstance(session, Mapping) or session.get("type") != "session":
            raise MatrixError(f"invalid {side} session envelope at response {index}")
        message = session.get("message")
        if not isinstance(message, Mapping) or not isinstance(message.get("payload"), Mapping):
            raise MatrixError(f"invalid {side} response payload at {index}")
        payload = message["payload"]
        method = expected["message"]["type"] if expected["type"] != "hello" else None
        if "requestId" in session or "requestId" in message:
            raise MatrixError(f"ambiguous {side} requestId at response {index}")
        if method in _CONFIG_EVENT_METHODS:
            events = received.get("events_before")
            if (not isinstance(events, list) or len(events) > _MAX_CONFIG_EVENTS
                    or not all(_config_event(event) for event in events)):
                raise MatrixError(f"invalid {side} config event sequence at response {index}")
        elif agent_suite and method is not None:
            try:
                missing.validate_pair(expected["message"], received, side)
            except ValueError as exc:
                raise MatrixError(f"invalid {side} missing-Agent evidence at response {index}: {exc}") from exc
        elif "events_after" in received or ("events_before" in received and not (label_suite and method in labels.METHODS)):
            raise MatrixError(f"unexpected {side} event sequence at response {index}")
        if lifecycle:
            if not isinstance(message.get("type"), str) or not project.valid_response(received, method):
                raise MatrixError(f"invalid {side} project evidence at response {index}")
        elif "file_after" in received:
            raise MatrixError(f"unexpected {side} project observation at response {index}")
        if method is None:
            if message.get("type") != "status" or payload.get("status") != "server_info":
                raise MatrixError(f"missing {side} server_info")
            continue
        request = expected["message"]
        response_type = method.removesuffix("request") + "response"
        if terminal_suite and method == terminals.WATCH:
            response_type = terminals.SNAPSHOT
        if agent_suite:
            response_type = missing.REPLIES.get(method, response_type)
        if (payload.get("requestId") != request["requestId"]
                or message.get("type") not in (response_type, "rpc_error")
                or payload.get("requestType", method) != method):
            raise MatrixError(f"uncorrelated {side} RPC response {index}")
        if message["type"] == "rpc_error" and not isinstance(payload.get("error"), str):
            raise MatrixError(f"malformed {side} rpc_error at response {index}")
    if terminal_suite:
        try:
            terminals.check(records, side, terminal_suite)
        except (KeyError, TypeError, ValueError) as exc:
            raise MatrixError(f"invalid {side} terminal evidence") from exc
    if usage_suite:
        try:
            usage.check(records, side)
        except (KeyError, TypeError, ValueError) as exc:
            raise MatrixError(f"invalid {side} usage evidence") from exc
    if script_suite:
        try:
            scripts.check(records, side)
        except (KeyError, TypeError, ValueError) as exc:
            raise MatrixError(f"invalid {side} script evidence") from exc
    if host_suite:
        try:
            hosts.check(records, side)
        except (KeyError, TypeError, ValueError) as exc:
            raise MatrixError(f"invalid {side} Host evidence") from exc
    if label_suite:
        try:
            labels.validate(trace, side)
        except ValueError as exc:
            raise MatrixError(f"invalid {side} label evidence: {exc}") from exc
    if listing and not directory.valid_directory(records, side):
        raise MatrixError(f"invalid {side} directory or cursor evidence")
    if history and not timeline.valid_history(records):
        raise MatrixError(f"invalid {side} Timeline history or cursor evidence")
    if registry:
        try:
            agent = None
            if side == "node":
                if directory_records is None:
                    base = Path(__file__).resolve().parent
                    source_trace = _load_json(base / "traces/node-directory.json")
                    _check_rpc_capture(source_trace, _load_json(base / "requests/directory.json"), "node")
                    directory_records = source_trace["records"]
                agent = workspace.agent_cursor(directory_records, side)
            return workspace.project(records, side, agent)
        except ValueError as exc:
            raise MatrixError(f"invalid {side} Workspace evidence: {exc}") from exc
    return None


# Only synthetic diagnostics explicitly reviewed in the isolated fixtures can
# be copied verbatim. Compare all values before applying this display policy.
_PUBLIC_PROBE_ERRORS = {
    hosts.UNSUPPORTED,
    "Agent identifier cannot be empty", "workspaceId is required", "Agent not found",
    "Agent not found: rp5l-absent", "Unknown agent 'rp5l-absent'",
    "Request is not integrated yet", "Invalid session request", "Invalid fetch_agents cursor",
    "Invalid fetch_workspaces cursor", "fetch_workspaces cursor does not match current sort",
    "fetch_agents cursor does not match current sort", "fetch_agents cursor does not match current query",
    "Label name cannot be empty", "Workspace not found", "Label not found", "A label with that name already exists",
}


def _archive_observation(payload: Mapping[str, Any]) -> dict[str, Any]:
    config = payload.get("config")
    key = "autoArchiveAfterMerge"
    if not isinstance(config, Mapping) or key not in config:
        return {}
    value = config[key]
    return {key: value if value is None or isinstance(value, bool) else "<redacted>"}


def _rpc_observation(record: Mapping[str, Any], *, lifecycle: bool = False, label_suite: bool = False,
                     agent_suite: bool = False, terminal_suite: bool = False, script_suite: bool = False,
                     usage_suite: bool = False) -> dict[str, Any]:
    message = record["message"]["message"]
    payload = message["payload"]
    fields: dict[str, Any] = {}
    for key in ("error", "code", "retryable", "retryAfterMs"):
        if key not in payload:
            continue  # Explicit null is retained; no inferred retry flags.
        value = payload[key]
        if (value is None or (key == "error" and isinstance(value, str)
                              and (value in _PUBLIC_PROBE_ERRORS or (agent_suite and value in missing.PUBLIC_ERRORS)
                                   or (usage_suite and value in usage.PUBLIC_ERRORS)
                                   or (script_suite and value == scripts.MISSING)
                                   or (terminal_suite and value in terminals.PUBLIC_ERRORS)))
                or (key == "code" and isinstance(value, str)
                    and (value == "invalid_cursor" or (label_suite and value in labels.PUBLIC_CODES)
                         or (agent_suite and value in missing.PUBLIC_CODES)
                         or re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", value)))
                or (key == "retryable" and isinstance(value, bool))
                or (key == "retryAfterMs" and type(value) in (int, float))):
            fields[key] = value
        elif key == "error" and isinstance(value, Mapping) and value.get("code") == "project_not_found":
            fields[key] = {"code": "project_not_found"}
        elif (lifecycle and message["type"] == "write_project_config_response" and payload.get("ok") is False
              and key == "error" and isinstance(value, Mapping) and value.get("code") == "stale_project_config"):
            fields[key] = {"code": "stale_project_config", "currentRevision": value["currentRevision"]}
        else:
            fields[key] = "<redacted>"
    result = {"response_type": message["type"], "error_fields": fields}
    if usage_suite and message["type"] == usage.REPLY:
        result.update(updates_before_completion=0, reports_field_present="reports" in payload)
    if usage_suite and message["type"] == usage.LEGACY_REPLY:
        result.update(providers=payload["providers"], fetchedAt=payload["fetchedAt"])
    if script_suite:
        result.update(workspaceId=payload["workspaceId"], scripts=payload["scripts"])
    if terminal_suite:
        result.update(terminals.observation(record))
    if message["type"] == hosts.REPLY:
        result.update(hosts.observation(record))
    if lifecycle:
        result.update(project.observation(record))
    if isinstance(payload.get("ok"), bool):
        result["ok"] = payload["ok"]
    if message["type"] in ("get_daemon_config_response", "set_daemon_config_response"):
        result["config"] = _archive_observation(payload)
    if agent_suite:
        result.update(missing.observation(record))
    elif label_suite:
        result.update(labels.observation(record))
    elif "events_before" in record:
        result["events_before"] = [
            {"status": "daemon_config_changed", "config": _archive_observation(event["message"]["payload"])}
            for event in record["events_before"]
        ]
    return result


def _rpc_repair(item: Mapping[str, Any]) -> dict[str, Any]:
    method = item["method"]
    action, test = {
        hosts.LIST: (
            "在 hosts_list 补齐 observe:true 的连接级订阅，返回初始 directory 和独立 subscriptionId；"
            "重放 on、again 并核对 after-off/after 无订阅字段。另测 hosts.changed 和断连释放，不把快照当作推送。", "cli_rpcs",
        ),
        "fetch_agent_request": (
            "区分空白标识与不存在的 Agent；前者核对 payload.error，后者保留 null 查询结果。", "cli_rpcs",
        ),
        "agent.queue.sync.request": (
            "核对 visible_queue_agent 和 sync_queue 的错误文本与合成 ID；保持现有可见性检查。", "provider_dispatch",
        ),
        "fetch_agent_timeline_request": (
            "复核缺失 Agent 时的类型化 Timeline 响应与 rpc_error；覆盖方向、空窗口、游标、projection 和 mergeWindow。", "timeline_dispatch",
        ),
        "get_daemon_config_request": (
            "对照空 home 默认值和两次 patch 后的 autoArchiveAfterMerge 读回；区分 OOS 字段、测试覆盖值与实际持久化设置，勿返回原始配置。", "cli_rpcs",
        ),
        "set_daemon_config_request": (
            "补齐受权的布尔 patch 分发，校验写入、daemon_config_changed 与响应顺序；重放 true 和 false 并核对后续 get。", "cli_rpcs",
        ),
        "daemon.config.reload.request": (
            "核对 appliedPaths、restartRequiredPaths 与变更推送，分离 Node 测试启动覆盖值，不照抄监听或 CORS 设置。", "cli_rpcs",
        ),
        "project.add.request": (
            "检查成功响应中 errorCode 的缺省与 null，以及 project_descriptor 的标识、host 键和图标版本；不要重写既有项目 ID。", "hosted_client_compat",
        ),
        "project.list.request": (
            "对照注册后及重启后的 projectKey、projectIconRevision 和 ID 形态，验证与 add 返回同一项目；区分描述符差异与注册丢失。", "hosted_client_compat",
        ),
        "read_project_config_request": (
            "先验证项目根已注册且可见；区分 project_not_found 与合法项目缺少配置的 ok=true。", "cli_rpcs",
        ),
        "write_project_config_request": (
            "核对 v0.21 请求解码与分发，未注册根应返回类型化 project_not_found；禁止写文件，已注册根另测 revision 冲突。", "cli_rpcs",
        ),
        "daemon.get_status.request": (
            "核对空 home 的 extraListeners、tailscale、relay、startedAt 及版本，区分部署差异与协议差异。", "cli_rpcs",
        ),
    }.get(method, (f"按请求向量复核 {method} 的响应类型和各差异字段。", "cli_rpcs"))
    if item["suite"] == usage.SUITE:
        action, test = usage.repair_action(item), "cli_rpcs"
    if item["suite"] == scripts.SUITE:
        action, test = scripts.repair_action(item), "workspace_script_tunnels"
    if item["suite"] in terminals.VECTORS:
        action, test = terminals.repair_action(item), "terminal_dispatch"
    if item["suite"] == missing.SUITE:
        action, test = missing.repair(item)
    if item["suite"] == labels.SUITE:
        test = "v021_directory"
        action = labels.repair_action(item)
    if item["suite"] == workspace.SUITE:
        test = "v021_directory"
        action = workspace.repair_action(item)
    if item["suite"] in directory.VECTORS:
        test = "v021_directory"
        action = directory.repair_action(item)
    if item["suite"] == "timeline":
        test = "timeline_dispatch"
        action = timeline.repair_action(item)
    if item["suite"] in project.VECTORS and method in project.CONFIG_METHODS:
        test = "hosted_client_compat"
        if method == "read_project_config_request" and item["suite"] == "project-edit":
            action = "以已存在的 3 字节 paseo.json 独立验证读取路径：检查注册和授权后读取实际内容及 stat 版本，禁止固定返回 null；核对编辑后的读回。"
        elif method == "read_project_config_request":
            action = "先打通首次写入，再从已授权项目根读取受限大小的 paseo.json，返回 config 和 mtimeMs/size；核对冲突后及进程重启后与文件一致。"
        elif item["request_id"] == "project-write-new":
            action = "补齐 v0.21 写入请求解码、授权与分发；仅当文件不存在时接受 null 版本，原子保存 {} 加换行，返回配置和文件版本。"
        elif item["request_id"] == "edit-retry":
            action = "在已授权根上以正确 mtimeMs 和 size 重试同一编辑；校验原子替换、返回新版本和随后的 API 读回，不要将无条件重试视为安全。"
        else:
            action = "在已存在配置的项目内串行检查 expectedRevision（含 null 和同大小过期时间）；返回 stale_project_config.currentRevision，不得覆盖原文件。"
    targets = ["crates/paseo-daemon/src/dispatch.rs", f"crates/paseo-daemon/tests/{test}.rs"]
    if item["suite"] == usage.SUITE:
        targets.extend(["crates/paseo-protocol/src/generated.rs", "scripts/tests/test_parity_usage.py"])
    elif item["suite"] == scripts.SUITE:
        targets.extend(["crates/paseo-daemon/src/workspace_scripts/mod.rs", "scripts/tests/test_parity_scripts.py"])
    elif item["suite"] in terminals.VECTORS:
        targets.extend(["crates/paseo-daemon/src/terminal_collections.rs", "scripts/tests/test_parity_terminals.py"])
    elif item["suite"] == hosts.SUITE:
        targets.extend(["crates/paseo-daemon/src/hosts.rs", "scripts/tests/test_parity_hosts.py"])
    elif item["suite"] == missing.SUITE:
        targets.append("scripts/tests/test_parity_agent_missing.py")
        if method in (missing.SEND, *missing.QUEUE, "agent.queue.sync.request", "cancel_agent_request"):
            targets.append("crates/paseo-daemon/src/provider_runs.rs")
        if item["status"] == "unsupported":
            targets.append("crates/paseo-protocol/src/generated.rs")
    elif item["suite"] == labels.SUITE:
        targets.append("crates/paseo-daemon/src/directory_subscriptions.rs")
    elif item["suite"] == workspace.SUITE:
        if method in (workspace.PARENTS, workspace.LIST, workspace.DETAIL):
            targets.append("crates/paseo-daemon/src/persistent_directory.rs")
        if method == workspace.LIST:
            targets.append("crates/paseo-daemon/src/discovery_page.rs")
        if method == workspace.ARCHIVE:
            targets.append("crates/paseo-daemon/src/directory_v021.rs")
    elif item["suite"] in directory.VECTORS:
        targets.append("crates/paseo-daemon/src/discovery_page.rs")
        if method == directory.HISTORY:
            targets.append("crates/paseo-protocol/src/generated.rs")
    elif item["suite"] == "timeline" and not item.get("timeline", {}).get("page_match"):
        targets.append("crates/paseo-daemon/src/durable_timeline.rs")
    elif method in ("project.add.request", "project.list.request"):
        targets.append("crates/paseo-daemon/src/persistent_directory.rs")
    elif method == "agent.queue.sync.request":
        targets.append("crates/paseo-daemon/src/provider_runs.rs")
    elif method == "daemon.config.reload.request":
        targets.append("crates/paseo-daemon/src/pairing_rpc.rs")
    elif method == "write_project_config_request":
        targets.append("crates/paseo-protocol/src/generated.rs")
    return {
        "id": f"repair:{item['id']}", "item_id": item["id"], "severity": item["severity"],
        "targets": targets, "action": action,
    }


def _handshake_report(left: list, right: list, index: int) -> dict[str, Any]:
    handshake = compare_trace_records(left[index:index + 2], right[index:index + 2])
    return {"handshake": handshake["status"],
            "handshake_changes": sum(len(row["changes"]) for row in handshake["mismatches"])}


def build_rpc_report(traces_dir: Path) -> dict[str, Any]:
    """Compare each RPC independently of server_info. Never promote the static inventory."""
    suites = []
    items = []
    repairs = []
    control = None
    terminal_control = None
    for suite in ("daemon-status", "empty-home", "config", *project.VECTORS, "timeline", *directory.VECTORS,
                  workspace.SUITE, labels.SUITE, missing.SUITE, hosts.SUITE, *terminals.VECTORS, scripts.SUITE, usage.SUITE):
        path = Path(__file__).resolve().parent / "requests" / f"{suite}.json"
        requests = _load_json(path)
        _validate_rpc_vector(requests, 5)
        lifecycle = suite in project.VECTORS
        listing = suite in directory.VECTORS
        label_suite = suite == labels.SUITE
        agent_suite = suite == missing.SUITE
        usage_suite = suite == usage.SUITE
        if usage.reviewed(requests) != usage_suite:
            raise MatrixError("usage vector does not match the reviewed suite")
        script_suite = suite == scripts.SUITE
        if scripts.reviewed(requests) != script_suite:
            raise MatrixError("script vector does not match the reviewed suite")
        terminal_suite = suite in terminals.VECTORS
        if terminals.reviewed(requests) != (suite if terminal_suite else None):
            raise MatrixError("terminal vector does not match the reviewed suite")
        if hosts.reviewed(requests) != (suite == hosts.SUITE):
            raise MatrixError("Host vector does not match the reviewed suite")
        if missing.reviewed(requests) != agent_suite:
            raise MatrixError("missing-Agent vector does not match the reviewed suite")
        if labels.reviewed(requests) != label_suite:
            raise MatrixError("label vector does not match the reviewed suite")
        if workspace.reviewed(requests) != (suite == workspace.SUITE):
            raise MatrixError("Workspace vector does not match the reviewed suite")
        if directory.reviewed(requests) != (suite if listing else None):
            raise MatrixError("directory vector does not match the reviewed suite")
        if timeline.reviewed(requests) != (suite == "timeline"):
            raise MatrixError("Timeline vector does not match the reviewed suite")
        if project.reviewed(requests) != (suite if lifecycle else None):
            raise MatrixError("project vector does not match the reviewed suite")
        node = _load_json(traces_dir / f"node-{suite}.json")
        rust = _load_json(traces_dir / f"rust-{suite}.json")
        if suite == workspace.SUITE and not control:
            raise MatrixError("Workspace replay requires the directory cursor source")
        node_slots = _check_rpc_capture(node, requests, "node", directory_records=control and control["upstream"])
        rust_slots = _check_rpc_capture(rust, requests, "rust")
        left, right = node["records"], rust["records"]
        evidence = {
            "name": suite, "vector_sha256": _sha256(path), "rpc_requests": len(requests),
            "upstream": node["source"], "rust_revision": rust["source_revision"],
            "binary_sha256": rust["binary_sha256"], **_handshake_report(left, right, 0),
        }
        split = len(requests)
        if suite == "project":
            split = project.restart_index(requests)
            hello_index = 2 * (split + 1)
            evidence["restart"] = {
                "before_request_id": project.RESTART_BEFORE, "hello_index": hello_index,
                **_handshake_report(left, right, hello_index),
                "upstream": project.restart_summary(left), "rust": project.restart_summary(right),
            }
        elif suite == "project-edit":
            evidence["seed_file"] = node["seed_file"]
            evidence["conditional_retry"] = {
                "upstream": project.retry_summary(left), "rust": project.retry_summary(right),
            }
        elif listing:
            evidence["directory_seed"] = node["directory_seed"]
            issued: dict[str, str] = {}
            if suite == "directory":
                control = {"upstream": left, "rust": right, "binary": rust["binary_sha256"]}
            else:
                if not control or control["binary"] != rust["binary_sha256"]:
                    raise MatrixError("directory capability probe requires the same Rust binary as the control")
                evidence["client_capabilities"] = node["client_capabilities"]
                try:
                    evidence["membership_vs_directory"] = {
                        side: directory.capability_effect(control[side], records)
                        for side, records in (("upstream", left), ("rust", right))
                    }
                except ValueError as exc:
                    raise MatrixError("directory capability probe does not repeat the control RPCs") from exc
        elif usage_suite:
            evidence["usage_features"] = {"upstream": usage.feature(left), "rust": usage.feature(right)}
        elif script_suite:
            evidence["script_seed"] = node["script_seed"]
            evidence["management_gate"] = {"upstream": scripts.feature(left), "rust": scripts.feature(right)}
        elif suite == terminals.LEGACY:
            terminal_control = {"upstream": left, "rust": right, "binary": rust["binary_sha256"],
                                "revision": rust["source_revision"]}
        elif suite == terminals.OWNED:
            if (not terminal_control or terminal_control["binary"] != rust["binary_sha256"]
                    or terminal_control["revision"] != rust["source_revision"]):
                raise MatrixError("terminal capabilities require the same Rust build as the control")
            evidence["client_capabilities"] = dict(terminals.CAPABILITIES)
            try:
                evidence["changes_vs_legacy"] = {
                    side: terminals.capability_effect(terminal_control[side], records, _trace_changes)
                    for side, records in (("upstream", left), ("rust", right))
                }
            except ValueError as exc:
                raise MatrixError("terminal capability probe does not repeat the control RPCs") from exc
        elif suite == "timeline":
            evidence["timeline_seed"] = node["timeline_seed"]
        elif agent_suite:
            evidence["agent_missing"] = {"barriers": missing.BARRIERS,
                                         "upstream": missing.summary(left, _trace_changes),
                                         "rust": missing.summary(right, _trace_changes)}
        elif label_suite:
            evidence["label_seed"] = node["label_seed"]
            evidence["labels"] = {"upstream": labels.summary(node), "rust": labels.summary(rust)}
        elif suite == workspace.SUITE:
            evidence["workspace_seed"] = node["workspace_seed"]
            agent_cursor = workspace.agent_cursor(control["rust"], "rust")
        suites.append(evidence)
        for ordinal, envelope in enumerate(requests):
            request = envelope["message"]
            index = 2 * ordinal + 3 + (2 if ordinal >= split else 0)
            expected, actual = left[index], right[index]
            # Compare the fixed empty-home and config exchanges literally, including events.
            # Do not suppress a changed epoch, cursor, timestamp, or request ID.
            before, after = expected, actual
            if suite == "daemon-status":
                before, after = normalize_observation(expected), normalize_observation(actual)
            changes = list(_trace_changes(before, after))
            options = {"lifecycle": lifecycle, "label_suite": label_suite, "agent_suite": agent_suite,
                       "terminal_suite": terminal_suite, "script_suite": script_suite, "usage_suite": usage_suite}
            observed = _rpc_observation(actual, **options)
            status = "changed" if changes else "match"
            if (changes and observed["response_type"] == "rpc_error"
                    and observed["error_fields"].get("code") == "UNSUPPORTED_REQUEST"
                    and expected["message"]["message"]["type"] != "rpc_error"):
                status = "unsupported"
            item = {
                "id": f"rpc:{suite}:{request['requestId']}", "suite": suite,
                "request_id": request["requestId"], "response_index": index,
                "method": request["type"], "ws_item_id": f"ws:{request['type']}",
                "upstream": _rpc_observation(expected, **options), "rust": observed,
                "status": status, "changes": changes,
                "severity": _item_severity("ws", {"name": request["type"]}) if changes else "info",
            }
            if terminal_suite or script_suite or usage_suite:
                item["request_fields"] = {k: v for k, v in request.items() if k not in ("type", "requestId")}
            if suite == workspace.SUITE:
                workspace.add_evidence(item, request, node_slots, rust_slots, agent_cursor)
            if listing:
                directory.add_evidence(item, left, right, issued)
            if suite == "timeline":
                timeline.add_evidence(item, expected, actual)
            if suite == "project":
                item["phase"] = "restarted" if ordinal >= split else "initial"
            items.append(item)
            if changes:
                repairs.append(_rpc_repair(item))
        if suite == workspace.SUITE:
            evidence["relations"] = workspace.compile_relations(node_slots, rust_slots, items, repairs, _trace_changes)
        if listing:
            evidence["directory"] = directory.summary(items[-len(requests):])
        if suite == "timeline":
            evidence["history"] = timeline.summary(items[-len(requests):])
    counts = Counter(item["status"] for item in items)
    different = bool(repairs) or any(s["handshake"] != "match" or s.get("restart", {}).get("handshake", "match") != "match"
                                     for s in suites)
    return {
        "schema_version": SCHEMA_VERSION, "status": "differences" if different else "match",
        "summary": {"methods": len({item["method"] for item in items}), "requests": len(items),
                    "changed": counts["changed"], "unsupported": counts["unsupported"], "match": counts["match"]},
        "suites": suites, "items": items, "repairs": repairs,
    }


def _command_rpc_report(args: argparse.Namespace) -> int:
    report = build_rpc_report(args.traces_dir)
    _write_json(args.report, report)
    print(_json_dump({"report": str(args.report), "status": report["status"], **report["summary"]}), end="")
    return 0 if report["status"] == "match" else 1


def _command_trace(args: argparse.Namespace) -> int:
    result = compare_trace_records(_read_trace(Path(args.upstream_trace)), _read_trace(Path(args.rust_trace)))
    if args.output:
        _write_json(Path(args.output), result)
    print(_json_dump(result), end="")
    return 0 if result["status"] == "match" else 1


def _command_probe_ws(args: argparse.Namespace) -> int:
    requests = _load_json(Path(args.requests))
    if not isinstance(requests, list):
        raise MatrixError("WS probe input must be a JSON array")
    records = capture_ws_trace(args.endpoint, requests, args.timeout)
    _write_json(Path(args.output), {"records": records, "complete": True, "responses_per_request": 1})
    print(_json_dump({"output": str(args.output), "requests": len(requests), "responses": len(requests)}), end="")
    return 0


def _command_probe_node(args: argparse.Namespace) -> int:
    requests = _load_json(Path(args.requests))
    if not isinstance(requests, list):
        raise MatrixError("Node probe input must be a JSON array")
    trace = capture_node_trace(Path(args.upstream), requests, args.timeout)
    _write_json(Path(args.output), trace)
    print(_json_dump({"output": str(args.output), "requests": trace["rpc_requests"], "records": len(trace["records"]), "complete": trace["complete"]}), end="")
    return 0


def _command_probe_rust(args: argparse.Namespace) -> int:
    requests = _load_json(Path(args.requests))
    if not isinstance(requests, list):
        raise MatrixError("Rust probe input must be a JSON array")
    trace = capture_rust_trace(args.rust_daemon, args.cargo_messages, requests, args.timeout, args.rust_root)
    _write_json(Path(args.output), trace)
    print(_json_dump({"output": str(args.output), "requests": trace["rpc_requests"], "records": len(trace["records"]), "complete": trace["complete"], "source_revision": trace["source_revision"], "binary_sha256": trace["binary_sha256"]}), end="")
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    snapshot = sub.add_parser("snapshot", aliases=["collect"], help="collect the read-only v0.21 upstream contract")
    snapshot.add_argument("--upstream", type=Path, default=DEFAULT_UPSTREAM)
    snapshot.add_argument("--output", type=Path, default=Path("scripts/parity/contracts.json"))
    snapshot.add_argument("--cli-timeout", type=float, default=10.0)
    snapshot.add_argument("--cli-time-budget", type=float, default=60.0, help="maximum total seconds spent on recursive CLI --help probes")
    snapshot.set_defaults(function=_command_snapshot)
    compare = sub.add_parser("compare", help="compare an upstream snapshot with Rust source")
    compare.add_argument("--contracts", type=Path, default=Path("scripts/parity/contracts.json"))
    compare.add_argument("--rust-root", type=Path, default=_default_rust_root())
    compare.add_argument("--report", type=Path, default=Path("scripts/parity/report.json"))
    compare.add_argument("--cli-timeout", type=float, default=10.0)
    compare.add_argument("--cli-time-budget", type=float, default=60.0)
    compare.add_argument("--allow", action="append", default=[])
    compare.set_defaults(function=_command_compare)
    check = sub.add_parser("check", help="run compare and return non-zero for unresolved differences")
    check.add_argument("--contracts", type=Path, default=Path("scripts/parity/contracts.json"))
    check.add_argument("--rust-root", type=Path, default=_default_rust_root())
    check.add_argument("--report", type=Path, default=Path("scripts/parity/report.json"))
    for command in (compare, check):
        evidence = command.add_mutually_exclusive_group()
        evidence.add_argument("--rust-cli", type=Path, help="built Rust CLI executable; only isolated --help is invoked")
        evidence.add_argument("--rust-cli-help", type=Path, help="saved complete Rust CLI help capture with revision and binary hash")
    check.add_argument("--cli-timeout", type=float, default=10.0)
    check.add_argument("--cli-time-budget", type=float, default=60.0)
    check.add_argument("--allow", action="append", default=[])
    check.set_defaults(function=_command_check)
    rpc = sub.add_parser("rpc-report", help="compare reviewed status and empty-home RPC pairs by request ID")
    rpc.add_argument("--traces-dir", type=Path, default=Path(__file__).resolve().parent / "traces")
    rpc.add_argument("--report", type=Path, default=Path("scripts/parity/rpc-report.json"))
    rpc.set_defaults(function=_command_rpc_report)
    trace = sub.add_parser("trace", help="compare two isolated JSON trace snapshots")
    trace.add_argument("--upstream-trace", type=Path, required=True)
    trace.add_argument("--rust-trace", type=Path, required=True)
    trace.add_argument("--output", type=Path)
    trace.set_defaults(function=_command_trace)
    probe = sub.add_parser("probe-ws", help="capture one response per JSON RPC request from an isolated loopback WebSocket")
    probe.add_argument("--endpoint", required=True, help="explicit loopback ws://host:port/path (port 6767 is forbidden)")
    probe.add_argument("--requests", type=Path, required=True, help="JSON file containing an array of request objects")
    probe.add_argument("--output", type=Path, required=True, help="trace JSON output; sensitive fields are redacted")
    probe.add_argument("--timeout", type=float, default=5.0, help="per-connect/frame timeout, at most 60 seconds")
    probe.set_defaults(function=_command_probe_ws)
    probe_node = sub.add_parser("probe-node", help="capture JSON RPCs from an isolated real v0.21 Node test daemon")
    probe_node.add_argument("--upstream", type=Path, default=DEFAULT_UPSTREAM)
    probe_node.add_argument("--requests", type=Path, required=True, help="session-wrapped JSON request objects; hello/local auth is added in a private temporary home")
    probe_node.add_argument("--output", type=Path, required=True, help="redacted JSON trace output")
    probe_node.add_argument("--timeout", type=float, default=5.0, help="per-connect/frame timeout, at most 60 seconds")
    probe_node.set_defaults(function=_command_probe_node)
    probe_rust = sub.add_parser("probe-rust", help="capture JSON RPCs from an isolated current-worktree Rust daemon")
    probe_rust.add_argument("--rust-daemon", type=Path, required=True, help="built executable from the current worktree")
    probe_rust.add_argument("--cargo-messages", type=Path, required=True, help="original successful cargo build --message-format=json stream")
    probe_rust.add_argument("--rust-root", type=Path, default=_default_rust_root(), help="worktree whose revision is recorded")
    probe_rust.add_argument("--requests", type=Path, required=True, help="session-wrapped JSON request objects; hello/local auth is added in a private temporary home")
    probe_rust.add_argument("--output", type=Path, required=True, help="redacted JSON trace output")
    probe_rust.add_argument("--timeout", type=float, default=5.0, help="per-connect/frame timeout, at most 60 seconds")
    probe_rust.set_defaults(function=_command_probe_rust)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return int(args.function(args))
    except MatrixError as exc:
        print(f"parity matrix error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
