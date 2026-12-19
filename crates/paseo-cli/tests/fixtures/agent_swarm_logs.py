#!/usr/bin/env python3
"""Read-only smoke test of agent-swarm's actual log reader against an isolated daemon.

Only extract the three log-reader functions; never initialize the controller or
load its config, bug queue, providers, or production daemon. No external writes.
"""
import ast
import os
from pathlib import Path
import subprocess
import sys
from types import MethodType, SimpleNamespace

binary, home, agent_id, swarm_source = sys.argv[1:]
names = {"clean_paseo_env", "_run_paseo_cmd", "_paseo_logs"}
source = ast.parse(Path(swarm_source).read_text())
functions = [node for node in ast.walk(source)
             if isinstance(node, ast.FunctionDef) and node.name in names]
assert len(functions) == len(names), "agent-swarm log reader contract changed"
namespace = {"os": os, "subprocess": subprocess}
exec(compile(ast.Module(body=functions, type_ignores=[]), swarm_source, "exec"), namespace)


def reject_issue(**_kwargs):
    raise AssertionError("agent-swarm reported a CLI failure")


runner = SimpleNamespace(cfg=SimpleNamespace(paseo_bin=binary, paseo_home=Path(home)),
                         _spool_paseo_issue=reject_issue)
runner._run_paseo_cmd = MethodType(namespace["_run_paseo_cmd"], runner)
text = namespace["_paseo_logs"](runner, agent_id, tail=18)
assert text, "agent-swarm could not read logs"
assert len(text.splitlines()) == 18, "agent-swarm received the wrong display tail"
sys.stdout.write(text)
