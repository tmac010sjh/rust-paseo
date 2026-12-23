# Paseo 只读终端看板

对应 [rp-5q PRD](../../docs/prd/rp-5q-cli-readonly-tui.md)。这是独立的 Rust example，不是 `rust-paseo` 的子命令。看板只消费输入，不会自行执行 CLI、连接 daemon、启动模型、打开远端地址或写回数据。

## 运行和验证

在工作树根目录运行，需主机编译队列、已有 Cargo 离线依赖和 Unix Python 3（标准库）。

```sh
python3 -B scripts/tui/verify.py
scripts/tui/.cache/paseo_tui --replay scripts/tui/sample.jsonl
scripts/tui/.cache/paseo_tui --filter 发布 --replay scripts/tui/sample.jsonl | less
```

第一条命令先检查本工作树的产物；需要编译时，实际执行以下唯一构建命令（队列脚本是公共目录内的主机设施，不在隔离 worktree 中）：

```sh
shared=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
CARGO_INCREMENTAL=1 CARGO_TARGET_DIR="$shared/target/shared-dev" RUST_PASEO_ISOLATE_HEAVY_WORKTREES=0 \
  "$shared/scripts/cargo-queued" build --locked --offline -p paseo-cli --bin rust-paseo --example paseo_tui
```

共享目录中的程序会被其他分支覆盖。验收脚本核对 Cargo `.d` 的工作树来源和依赖时间，将两个程序和 `.d` 暂存于已忽略的 `scripts/tui/.cache/`，可删除。每次验收都在编译槽外实跑本分支 `rust-paseo` 和 `paseo_tui`，不缓存输出。真实 CLI 清空继承环境，在临时 HOME 和独立 `--home` 下运行空目录 `status --json`（必须为 `not_probed`），并分别对缺失、空目录执行 `doctor --offline --json`。程序不启动服务或占用端口。手动验证管道：

```sh
(
  tmp=$(mktemp -d scripts/tui/.cache/test.XXXXXXXX) || exit 1
  tmp=$(realpath "$tmp")
  mkdir -m 700 "$tmp/user" "$tmp/local"
  env -i HOME="$tmp/user" PATH=/usr/bin:/bin scripts/tui/.cache/rust-paseo \
    --home "$tmp/local" doctor --offline --json | scripts/tui/.cache/paseo_tui -
  rmdir "$tmp/user" "$tmp/local" "$tmp"
)
```

## 输入、交互与限制

- `paseo_tui [--filter TEXT] [--replay] [FILE|-]`。默认 stdin，一份 JSON（可多行）；`--replay` 要求 JSONL，一行一个独立快照，勿直接拼接缩进的 CLI 输出。可混合 `ls --json` 会话数组、`status --json`、`doctor --offline --json`。见 [sample.jsonl](sample.jsonl)。
- 文件 + stdin/stdout 均为 TTY 时打开最后一个有效帧。`p/n` 或左右键切换帧，`j/k` 或下上键滚动，`g/G` 跳到首尾。`/` 输入筛选词，按会话展示内容匹配（忽略大小写，支持中文），退格删一个字符、Ctrl-U 清空、Enter 确认、Esc 取消。`/` 后直接 Enter 取消筛选。诊断与 daemon 状态不受会话筛选影响。`q` 退出；Ctrl-C 或 SIGINT 退出码 130，SIGTERM 143。Ctrl-Z 中断退出，不挂起原始终端。
- 其他情况走纯文本模式，按时间顺序打印保留的有效帧。`bad` 是丢弃的坏帧数，`dropped` 是淘汰的旧有效帧数，`truncated` 是未展示的会话数。空数组有效；无有效帧、读取失败或超过总限额退出码 2。不回显文件名或坏帧原文。
- 单快照 256 KiB，回放最多 8 MiB、4096 个非空帧；坏帧或过长行整帧跳过，不解析尾部。只保留最近 32 个有效帧的展示字段，单帧至多 256 行；会话状态、ID、名称、提供方分别至多 24、7、96、48 个 Unicode 标量，筛选上限 64。只对保留的展示字段筛选，不检索隐藏详情。窄屏对非 ASCII 字符保守预留两列，不切断 UTF-8；不是完整的字素簇排版器。
- 不展示路径、标签、诊断消息和详情、凭据等非必要字段。含控制字符、方向控制或常见密钥标记的展示字段整段隐藏。任意自由文本仍可能含有未识别的隐私，源文件未被改写，勿用本工具代替分享前的人工脱敏。

## 验收记录与边界

本分支在 Linux aarch64、Python 3.12.3 上通过 `python3 -B scripts/tui/verify.py`，并在复用已核对的同分支产物时再次通过。`offline.py` 逐行断言回放结果、过滤、坏帧恢复和上限。两份真实离线诊断从 `home error` 变为 `home ok`，各有六项检查，`daemon` 和 `relay` 均为 `skipped`；真实 `status` 为 `stopped` / `not_probed`。

`interaction.py` 覆盖管道两端单独连接 TTY，以及真实控制 PTY 中的筛选、滚动、切帧、80×6 → 21×5 → 1×1 → 100×12 缩放；`q`、Ctrl-C、SIGINT、SIGTERM 四次退出均核对了退出码、整份 termios 和光标/备用屏切换序列。未测 macOS、BSD、Windows、实体终端、远程终端与复用器。SIGKILL、设备断开后无法保证屏幕恢复。未调用线上 `ls` 或任何真实模型，会话使用离线样例。
