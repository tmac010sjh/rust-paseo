#!/usr/bin/env python3
"""Launch the rust-paseo parallel development Web console on ONE Portal.

Reuses rust-atool's battle-tested pi_parallel_web / pi_parallel_dev / pi_parallel_swarm
engine with rust-paseo's own suite layout and branding (PRD docs/prd/rust-paseo-parallel-web.md).
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

RUST_ATOOL_SCRIPTS = Path("/home/ubuntu/ws/project/rust-atool/scripts")
if str(RUST_ATOOL_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(RUST_ATOOL_SCRIPTS))

import pi_parallel_web as web  # noqa: E402

RUST_PASEO_SUITES = [
    {
        "key": "core-foundation",
        "title": "🧱 Wave 1：协议、E2EE 安全与基础引擎",
        "replaces": "@getpaseo/protocol + @getpaseo/relay + storage/git/pty",
        "desc": "Noise E2EE 加密中继、核心协议 Schema、~/.paseo 兼容存储与 TTL 清理、有界异步 Git 与原生 Rust PTY",
        "tools": [
            {"key": "protocol", "name": "协议 Schema", "ids": ["rp-1a-protocol-schema"]},
            {"key": "relay", "name": "Noise E2EE 中继", "ids": ["rp-1b-relay-noise-e2ee"]},
            {"key": "storage", "name": "兼容存储与索引", "ids": ["rp-1c-storage-index"]},
            {"key": "git", "name": "Git/Worktree 引擎", "ids": ["rp-1d-git-worktree-service"]},
            {"key": "pty", "name": "原生 PTY 终端", "ids": ["rp-1e-pty-terminal"]},
        ],
    },
    {
        "key": "providers",
        "title": "🤖 Wave 2：核心 Agent Provider 适配层",
        "replaces": "@getpaseo/server/agent/providers/{pi,claude,codex} + agy (Antigravity)",
        "desc": "原生流式 Pi（第一优先）、Claude、Codex 与 Antigravity（agy）Provider 适配器及 Singleflight 目录缓存",
        "tools": [
            {"key": "pi-prov", "name": "Pi Provider", "ids": ["rp-2a-provider-pi"]},
            {"key": "claude-codex", "name": "Claude/Codex Provider", "ids": ["rp-2b-provider-claude-codex"]},
            {"key": "antigravity-prov", "name": "Antigravity Provider", "ids": ["rp-2c-provider-antigravity"]},
        ],
    },
    {
        "key": "daemon-cli",
        "title": "⚡ Wave 3：高并发 Tokio Daemon 与 Rust CLI",
        "replaces": "Node Paseo Daemon + @getpaseo/cli",
        "desc": "多线程无锁分片 Daemon、远端 Relay 高优通道、单二进制高速 CLI 与进程托管恢复",
        "tools": [
            {"key": "daemon-ws", "name": "Daemon WS 核心", "ids": ["rp-3a-daemon-ws-core"]},
            {"key": "daemon-relay", "name": "Relay 中继桥接", "ids": ["rp-3b-daemon-relay-bridge"]},
            {"key": "rust-cli", "name": "Rust Paseo CLI", "ids": ["rp-3c-rust-cli"]},
            {"key": "daemon-life", "name": "Daemon 托管恢复", "ids": ["rp-3d-daemon-lifecycle-supervisor"]},
        ],
    },
    {
        "key": "verify-cutover",
        "title": "🏁 Wave 4：互通对拍、50 并发压测与灰度预案",
        "replaces": "全链路兼容性验收、性能基准与主干集成",
        "desc": "@getpaseo/client 真客户端互通、50 并发 P99<50ms 压测调优、灰度切流预案与常驻主干合入",
        "tools": [
            {"key": "node-compat", "name": "Node 客户端互通", "ids": ["rp-4a-node-client-compat-e2e"]},
            {"key": "bench", "name": "高并发压测调优", "ids": ["rp-4b-high-concurrency-bench"]},
            {"key": "cutover", "name": "灰度割接预案", "ids": ["rp-4c-cutover-readiness-pack"]},
            {"key": "merge-main", "name": "常驻主干合入", "ids": ["merge-integration-main"]},
            {"key": "ops-guardian", "name": "自主巡检与并发调度", "ids": ["ops-dispatch-guardian"]},
        ],
    },
]


def _patch_html_for_rust_paseo() -> None:
    html = web.HTML_PAGE
    suites_js = "const ANDROID_TOOLCHAIN_SUITES = " + json.dumps(RUST_PASEO_SUITES, ensure_ascii=False, indent=2) + ";"
    html, count = re.subn(
        r"const ANDROID_TOOLCHAIN_SUITES = \[.*?\];",
        suites_js,
        html,
        count=1,
        flags=re.S,
    )
    if count != 1:
        raise RuntimeError(f"Expected 1 ANDROID_TOOLCHAIN_SUITES block in pi_parallel_web.HTML_PAGE, got {count}")
    html = html.replace("https://one.215566.xyz/#/rust-atool", "https://one.culab.top/#/rust-paseo")
    html = html.replace("Android 工具链 Rust 替换进度", "rust-paseo 模块构建进度")
    web.HTML_PAGE = html


def main() -> int:
    _patch_html_for_rust_paseo()
    return web.main()


if __name__ == "__main__":
    raise SystemExit(main())
