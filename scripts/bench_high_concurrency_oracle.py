#!/usr/bin/env python3
"""Independent v0.21.0 / historical v0.18.2 schema Oracle for the benchmark request corpus.

No server connection, no credentials, no production data. --candidate is an argv
list (last option), never evaluated by a shell. Without it this is reference-only,
not proof of Rust wire compatibility or a performance comparison.
"""

import argparse
import asyncio
import json
from pathlib import Path
import sys
import tempfile

from benchlib.process import isolated_env, stop_child

HERE = Path(__file__).resolve().parent
DEFAULT_NODE_ROOT = Path("/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli")
LATEST_NODE_ROOT = Path("/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/cli")


def node_reference(latest, root=None):
    if latest:
        return '0.21.0', root or LATEST_NODE_ROOT
    return '0.18.2', root or DEFAULT_NODE_ROOT


def load_corpus(path):
    corpus = json.loads(path.read_text())
    if not isinstance(corpus, list) or not corpus:
        raise ValueError("invalid_corpus")
    ids = set()
    for case in corpus:
        if (not isinstance(case, dict) or not isinstance(case.get("id"), str)
                or case["id"] in ids or type(case.get("expected_accept")) is not bool
                or not isinstance(case.get("message"), dict)):
            raise ValueError("invalid_corpus")
        ids.add(case["id"])
    return corpus


def index_results(text, corpus):
    expected = {case["id"] for case in corpus}
    result = {}
    for line in text.splitlines():
        item = json.loads(line)
        if (not isinstance(item, dict) or not isinstance(item.get("id"), str)
                or item["id"] not in expected
                or item["id"] in result or type(item.get("accepted")) is not bool
                or (item["accepted"] and not isinstance(item.get("normalized"), dict))):
            raise ValueError("invalid_validator_output")
        result[item["id"]] = item
    if result.keys() != expected:
        raise ValueError("incomplete_validator_output")
    return result


def json_equivalent(left, right):
    # Python treats True == 1, which would hide a real wire-type mismatch.
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(json_equivalent(left[k], right[k]) for k in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(json_equivalent(a, b) for a, b in zip(left, right))
    return left == right


def compare_results(reference, candidate):
    differences = []
    for case_id, expected in reference.items():
        actual = candidate[case_id]
        if expected["accepted"] != actual["accepted"]:
            differences.append({"id": case_id, "reason": "acceptance_mismatch"})
        elif expected["accepted"] and not json_equivalent(expected["normalized"], actual["normalized"]):
            differences.append({"id": case_id, "reason": "normalized_message_mismatch"})
    return differences


async def invoke(argv, corpus, outbound=False):
    data = "".join(json.dumps({"id": case["id"], **({"wire": case["wire"]} if outbound else {"message": case["message"]})}) + "\n"
                   for case in corpus).encode()
    with tempfile.TemporaryDirectory(prefix="paseo-bench-oracle-") as directory:
        root = Path(directory)
        child = await asyncio.create_subprocess_exec(
            *argv, env=isolated_env(root), start_new_session=True,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            stdout, _ = await asyncio.wait_for(child.communicate(data), 30)
            if child.returncode:
                raise RuntimeError("validator_failed")
            return index_results(stdout.decode(), corpus)
        finally:
            await stop_child(child)


async def run(args):
    if args.outbound_frames:
        corpus = [json.loads(line) for line in args.outbound_frames.read_text().splitlines() if line.strip()]
        if not corpus or len({case["id"] for case in corpus}) != len(corpus):
            raise ValueError("invalid_outbound_capture")
        for case in corpus:
            case["expected_accept"] = True
            if not isinstance(case.get("wire"), str):
                raise ValueError("missing_wire_text")
    else:
        corpus = load_corpus(args.corpus)
    version, root = node_reference(args.latest, args.node_root)
    node_argv = [args.node, str(HERE / "bench_oracle_node.mjs"), str(root)]
    if args.latest:
        node_argv.append('--latest')
    if args.outbound_frames:
        node_argv.append("--outbound")
    reference = await invoke(node_argv, corpus, outbound=bool(args.outbound_frames))
    differences = [{"id": case["id"], "reason": "corpus_expectation_mismatch"}
                   for case in corpus if reference[case["id"]]["accepted"] != case["expected_accept"]]
    if args.outbound_frames:
        differences += [{"id": case["id"], "reason": "outbound_normalization_mismatch"}
                        for case in corpus if reference[case["id"]]["accepted"]
                        and not json_equivalent(reference[case["id"]]["normalized"], json.loads(case["wire"]))]
    if args.candidate:
        candidate = await invoke(args.candidate, corpus, outbound=bool(args.outbound_frames))
        differences += compare_results(reference, candidate)
    return {
        "schema_version": 1,
        "measurement_kind": "protocol_schema_oracle",
        "baseline": f"@getpaseo/protocol@{version}",
        "mode": "outbound_wire_capture" if args.outbound_frames else ("differential" if args.candidate else "reference_only"),
        "sources": sorted({case.get("source", "corpus") for case in corpus}),
        "cases": len(corpus),
        "accepted": sum(item["accepted"] for item in reference.values()),
        "rejected": sum(not item["accepted"] for item in reference.values()),
        "candidate_checked": bool(args.candidate),
        "passed": not differences,
        "differences": differences,
        "metrics_note": "Schema-only fixed corpus; no WS/daemon/CLI or performance claim.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", default="node")
    parser.add_argument("--node-root", type=Path)
    parser.add_argument("--latest", action="store_true", help="use the read-only v0.21.0 reference")
    parser.add_argument("--corpus", type=Path, default=HERE / "fixtures/high_concurrency_requests.json")
    parser.add_argument("--outbound-frames", type=Path, help="JSONL of actual outbound {id,source,wire} frames")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--candidate", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    try:
        report = asyncio.run(run(args))
    except (OSError, ValueError, RuntimeError, asyncio.TimeoutError):
        print(json.dumps({"schema_version": 1, "error": "oracle_failed"}))
        return 1
    text = json.dumps(report, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n")
    print(text)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
