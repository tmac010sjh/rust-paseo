"""Separately pinned CLI, WS, API and config backward-compatibility profile. No current-tree fallback."""
import hashlib
import json

from catalog import DOMAINS, digest, compile_plan, validate_plan
from api import load_api
from config import load_config
from sdk import load_sdk
from wire import load_wire
from cli_config import attach_cli_config
from cli_list import attach_cli_list
from regressions import attach_history
import obligations
from oracle import CATALOG, LEGACY_VERSION, verify_sources

LEGACY_SHA256 = 'c96f7f78163de0fbd28a99e14bc4ba51ae8bac653e111bf364d9fb90b91a9258'


def verify_legacy_snapshot(raw):
    if hashlib.sha256(raw).hexdigest() != LEGACY_SHA256:
        raise ValueError('unreviewed legacy snapshot')
    return json.loads(raw)


def load_legacy():
    snapshot = verify_legacy_snapshot((CATALOG / 'legacy/snapshot.json').read_bytes())
    oracle, tree = verify_sources(snapshot, legacy=True)
    specs = json.loads((CATALOG / 'legacy-cases.json').read_bytes())
    plan = compile_plan(specs, tree, version=LEGACY_VERSION)
    plan.extend(load_wire(oracle, DOMAINS, legacy=True))
    plan.extend(load_api(oracle, DOMAINS, legacy=True))
    plan.extend(load_config(oracle, DOMAINS, legacy=True))
    load_sdk(plan, legacy=True)
    attach_cli_config(plan, legacy=True)
    attach_cli_list(plan, legacy=True)
    attach_history(plan, legacy=True)
    obligations.reserve(plan, True)
    validate_plan(plan, snapshot)
    obligations.bind(plan, True, digest)
    return oracle, plan
