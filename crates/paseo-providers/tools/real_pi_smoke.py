#!/usr/bin/env python3
"""Real Pi CLI smoke: Rust and upstream adapters, isolated loopback SSE only.

Uses a minimal environment and freshly generated model config with a dummy key.
No host Pi/Paseo config, external API, daemon, or production port is used.
"""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import tempfile
import threading


class MockModel(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        users = [m["content"] for m in request.get("messages", []) if m.get("role") == "user"]
        prompts = []
        for content in users:
            prompts.append(content if isinstance(content, str) else "".join(
                part.get("text", "") for part in content if part.get("type") == "text"))
        # Save only fixture prompts and model identity, never request headers/system text.
        self.server.samples.append({"model": request.get("model"), "prompts": prompts})
        if (self.path != "/v1/chat/completions" or request.get("model") != "gpt-6.1-sol"
                or not prompts or prompts[-1] not in ["rp-first", "rp-second", "rp-resume"]):
            self.send_error(400, "unexpected local fixture request")
            return
        text = f"local:{prompts[-1]};history={len(prompts)}"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        for delta, finish in [({"role": "assistant", "content": ""}, None),
                              ({"reasoning_content": "Local fixture reasoning."}, None),
                              ({"content": text[:6]}, None), ({"content": text[6:]}, None),
                              ({}, "stop")]:
            chunk = {"id": "local-fixture", "object": "chat.completion.chunk", "created": 1,
                     "model": "gpt-6.1-sol", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
            self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
            self.wfile.flush()
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


def run(command, env):
    with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, start_new_session=True) as child:
        try:
            stdout, _stderr = child.communicate(timeout=110)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.communicate()
            raise RuntimeError("isolated probe exceeded 110s; stderr omitted") from None
        if child.returncode:
            # Only these controlled probes emit stdout; inherited diagnostics stay private.
            raise RuntimeError(f"isolated probe exited {child.returncode}; diagnostics omitted")
        return json.loads(stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--pi", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    crate = Path(__file__).resolve().parent.parent
    node = shutil.which("node")
    if not node:
        parser.error("node is required for the independent upstream probe")
    samples, results = [], []
    server = ThreadingHTTPServer(("127.0.0.1", 0), MockModel)
    server.samples = samples
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with tempfile.TemporaryDirectory(prefix="rp-pi-real-") as directory:
            root = Path(directory)
            for label, program in [("rust", [str(args.binary.resolve())]),
                                   ("node", [node, str(crate / "tools/pi_real_oracle.mjs")])]:
                home, cwd = root / label / "home", root / label / "cwd"
                agent = home / ".pi/agent"
                agent.mkdir(parents=True, mode=0o700)
                cwd.mkdir(parents=True)
                model = {"providers": {"xc": {"api": "openai-completions",
                    "baseUrl": f"http://127.0.0.1:{server.server_port}/v1", "apiKey": "local-fixture-only",
                    "models": [{"id": "gpt-6.1-sol", "reasoning": True,
                        "thinkingLevelMap": {"max": "max"}, "contextWindow": 128000, "maxTokens": 1024,
                        "compat": {"supportsReasoningEffort": True}}]}}}
                (agent / "models.json").write_text(json.dumps(model))
                # These test settings disable background work; only explicit prompts hit the mock.
                (agent / "settings.json").write_text(json.dumps({
                    "compaction": {"enabled": False}, "retry": {"enabled": False}, "cacheWarming": "off"}))
                env = {"PATH": os.environ["PATH"], "LANG": "C.UTF-8", "HOME": str(home),
                       "PI_CODING_AGENT_DIR": str(agent), "PASEO_HOME": str(home / ".paseo"), "PI_OFFLINE": "1"}
                if "PASEO_PI_ORACLE_ROOT" in os.environ:
                    env["PASEO_PI_ORACLE_ROOT"] = os.environ["PASEO_PI_ORACLE_ROOT"]
                before = len(samples)
                result = run([*program, str(args.pi.resolve()), str(cwd), str(home)], env)
                info = result["inspect"]
                assert (info["provider"], info["model"], info["thinkingOptionId"]) == ("pi", "xc/gpt-6.1-sol", "max")
                assert info["modeId"] is None and info["sessionId"]
                assert result["same_process_two_turns"] and result["resumed_same_session"]
                assert [turn["text"] for turn in result["turns"]] == [
                    f"local:{prompt};history={i}" for i, prompt in enumerate(["rp-first", "rp-second", "rp-resume"], 1)]
                assert all(turn["terminal"] == "turn_completed" for turn in result["turns"])
                actual = samples[before:]
                assert [s["prompts"] for s in actual] == [["rp-first"], ["rp-first", "rp-second"], ["rp-first", "rp-second", "rp-resume"]]
                del info["sessionId"]  # Nondeterministic native identity; equality on resume checked in probes.
                result["requests"] = len(actual)
                results.append(result)
            assert results[0]["inspect"] == results[1]["inspect"]
            assert results[0]["turns"] == results[1]["turns"]
            pkg = Path(args.pi.resolve()).parents[2] / "package.json"
            pi_version = json.loads(pkg.read_text())["version"]
        report = {"result": "matched", "pi_version": pi_version,
                  "scope": "real Pi CLI via Rust and original v0.18.2 adapters; loopback ephemeral mock SSE only; 2 turns then native-file resume; minimal environment and temporary home/cwd/config; no external model/daemon/relay",
                  "requests_total": len(samples), "implementations": results}
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report), flush=True)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


if __name__ == "__main__":
    main()
