"""Narrow source locators for v0.21 session errors and CLI prompt read failures."""

from __future__ import annotations

import re
from typing import Iterator

# Do not walk the bundled server: it includes generated Web UI and dependencies.
SESSION = "server/dist/server/server/session.js"
SERVER_FILES = {
    SESSION: "SessionRequestError",
    "server/dist/server/server/workspace-labels/internal/service.js": "WorkspaceLabelError",
}

# Match only standalone throws and the formatted this.emit({type: "rpc_error", ...})
# envelope. No data-flow guesses for shorthand `code`, nested objects or calls.
# Consume comments and strings first so examples don't become evidence.
_TOKENS = re.compile(r'''
    //[^\n]* | /\*[\s\S]*?(?:\*/|\Z)
    | "(?:\\[\s\S]|[^"\\\n])*" | '(?:\\[\s\S]|[^'\\\n])*' | `(?:\\[\s\S]|[^`\\])*`
    | ^(?:function[ \t]+|[ ]{4}(?:async[ \t]+)?)(?P<scope>[a-zA-Z_$][\w$]*)\([^()\n]*\)[ \t]*\{
    | ^(?P<end>(?:[ ]{4})?\})[ \t]*$
    | ^[ \t]*this\.emit\(\{\s*type:\s*"rpc_error",\s*payload:\s*\{\s*
      requestId(?::\s*request\.requestId)?,\s*requestType:\s*(?:msg\.type|request\.type|"[a-z_.]+"),\s*
      error:\s*(?:message|`Request\ failed:\ \$\{err\.message\}`|(?:error\ instanceof\ Error\ \?\ error\.message\ :\ )?"[^"\n]*"),\s*
      code:\s*(?:error\s+instanceof\s+(?P<guard>[A-Za-z_$][\w$]*Error)\s*\?\s*error\.code\s*:\s*)?
      "(?P<reply>[a-z][a-z0-9_.-]*)",\s*\},\s*\}\);
    | ^[ \t]*throw\s+new\s+(?P<ctor>SessionRequestError|WorkspaceLabelError)\s*\(\s*
      (?P<quote>["'])(?P<code>[a-z][a-z0-9_.-]*) (?P=quote)\s*,
''', re.MULTILINE | re.VERBOSE)


def server_literals(path: str, text: str) -> Iterator[tuple[str, dict]]:
    constructor = SERVER_FILES[path]
    scope = None
    start, line = 0, 1
    for match in _TOKENS.finditer(text):
        if match["scope"]:
            scope = match["scope"]
        elif match["end"]:
            scope = None
        elif match["ctor"] == constructor or (match["reply"] and path == SESSION):
            field = "reply" if match["reply"] else "code"
            line += text.count("\n", start, match.start(field))
            start = match.start(field)
            syntax = "rpc_error.payload.code" if match["reply"] else f"throw new {constructor}"
            site = {"path": path, "line": line, "syntax": syntax}
            if match["guard"]:
                site["fallback_unless"] = match["guard"]
            if scope:
                site["scope"] = scope
            yield match[field], site


# v0.21's minified send helper rethrows coded errors from readFile before its
# PROMPT_FILE_READ_ERROR fallback. Match the actual import, call and catch binding;
# the platform-specific forwarded value is NOT a literal in this code path.
_READ_IMPORT = re.compile(r'import\{readFile as ([\w$]+)\}from"node:fs/promises"')
_PROMPT_READ = re.compile(
    r'\b(?P<file>[\w$]+)=[\w$]+\.promptFile\?\.trim\(\);[^\n]{0,512}?Usage: paseo agent send '
    r'[^\n]{0,160}?try\{return await (?P<read>[\w$]+)\([\w$]+\((?P=file)\),"utf8"\)\}'
    r'catch\((?P<err>[\w$]+)\)\{if\((?P=err)&&typeof (?P=err)=="object"&&"code"in (?P=err)\)throw (?P=err);'
    r'[^{}\n]{0,128}?throw\{code:(?P<fallback>"PROMPT_FILE_READ_ERROR")')


def prompt_forwarders(text: str) -> dict[int, dict]:
    """Key by the fallback token's offset, not the shared minified line number."""
    if '"PROMPT_FILE_READ_ERROR"' not in text:
        return {}
    reads = set(_READ_IMPORT.findall(text))
    locators = {}
    for match in _PROMPT_READ.finditer(text):
        if match["read"] in reads:
            pos = match.start("read")
            locators[match.start("fallback")] = {
                "syntax": "send --prompt-file: readFile / rethrow if code present",
                "line": text.count("\n", 0, pos) + 1, "column": pos - text.rfind("\n", 0, pos),
            }
    return locators
