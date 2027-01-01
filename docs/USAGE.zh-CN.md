# `rust-paseo` 详细使用文档

<p>
  <a href="./USAGE.md">English</a> &nbsp;|&nbsp; <strong>简体中文</strong> &nbsp;·&nbsp;
  <a href="../README.zh-CN.md">返回 README</a>
</p>

本文档面向希望完整掌握 `rust-paseo` 的开发者与运维人员，涵盖安装构建、目标选择、首次配对（`onboard`）、守护进程运维与原子部署、鉴权与 Noise E2EE 中继、Agent/项目/工作区/Git Worktree 全流程操作、配置文件与环境变量、故障排查及 Rust SDK 接入。

## 目录

1. [安装与二进制说明](#1-安装与二进制说明)
2. [目标选择、传输协议与全局参数](#2-目标选择传输协议与全局参数)
3. [首次配置与配对（`onboard`）](#3-首次配置与配对onboard)
4. [守护进程生命周期与部署运维](#4-守护进程生命周期与部署运维)
5. [认证、密码管理与 Noise E2EE 中继](#5-认证密码管理与-noise-e2ee-中继)
6. [项目、Agent、工作区与远端主机管理](#6-项目agent工作区与远端主机管理)
7. [配置文件（`config.json`）、磁盘目录与环境变量](#7-配置文件configjson磁盘目录与环境变量)
8. [诊断体检（`doctor`）、平滑迁移与常见问题](#8-诊断体检doctor平滑迁移与常见问题)
9. [Rust 客户端 SDK（`paseo-client`）](#9-rust-客户端-sdkpaseo-client)

---

## 1. 安装与二进制说明

### 方式一：下载预编译二进制（GitHub Releases）

[GitHub Releases](https://github.com/tmac010sjh/rust-paseo/releases/latest) 自动发布 Linux `x86_64` 与 `aarch64` 原生压缩包及 `SHA256SUMS` 校验文件：

```bash
mkdir -p /tmp/rust-paseo-dl && cd /tmp/rust-paseo-dl
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS --ignore-missing

# 按宿主机架构选择压缩包：
#   x86_64:  rust-paseo-linux-x86_64.tar.gz
#   aarch64: rust-paseo-linux-aarch64.tar.gz
tar -xzf rust-paseo-linux-x86_64.tar.gz
./rust-paseo --version
```

安装到 `PATH`（可选）：

```bash
install -m 0755 ./rust-paseo ~/.local/bin/rust-paseo
# 如宿主机未安装原版 Node Paseo，也可创建兼容软链：
# ln -sf ~/.local/bin/rust-paseo ~/.local/bin/paseo
```

### 方式二：从源码编译

需要支持 **Rust Edition 2024** 的工具链（`rustc >= 1.85`）：

```bash
git clone https://github.com/tmac010sjh/rust-paseo.git
cd rust-paseo

# 单二进制 CLI + 内置守护进程（推荐）
cargo build --locked --release -p paseo-cli --bin rust-paseo
./target/release/rust-paseo --version

# 可选：启用 mimalloc 内存分配器
cargo build --locked --release -p paseo-cli --bin rust-paseo --features mimalloc

# 可选：独立守护进程二进制（适合自定义进程托管 / systemd）
cargo build --locked --release -p paseo-daemon --bin paseo-daemon
```

| 二进制文件 | 所属 Crate | 适用场景 |
| :--- | :--- | :--- |
| `rust-paseo` | `paseo-cli` | 一体化单二进制 CLI 与内置 Daemon 入口（`onboard` / `daemon start` / `run` / `ls` / `logs` 等） |
| `paseo-daemon` | `paseo-daemon` | 独立前台守护进程，支持显式指定 Provider 路径、Worker 线程数与 MCP 监听地址 |

---

## 2. 目标选择、传输协议与全局参数

每条 CLI 命令在发起任何网络或磁盘操作前，都会确定唯一的 Daemon 目标。

### 目标解析优先级

1. 显式命令行参数 `--home <path>`（本地目录，支持 `~` 展开）。
2. 显式命令行参数 `--host <endpoint>`（显式或远端连接地址）。
3. 环境变量 `PASEO_HOME` 或 `PASEO_HOST`。
4. 默认本地目录：`~/.paseo`。

> **防误连保护**：同时传入 `--home` 和 `--host`（或同时设置了 `PASEO_HOME` 和 `PASEO_HOST` 而未用参数消歧）会立即报错 `TARGET_AMBIGUOUS`；重复传入值不同的 `--home` 或 `--host` 同样直接拒绝。
>
> **仅限本地的操作**：`onboard`、`daemon start`、`daemon stop`、`daemon restart`、`daemon set-password` 必须操作本地 `--home`（不支持 `--host`）。

### 支持的传输方式

- **本地 `--home`**：读取 `<home>/paseo.pid`，优先走发布的 Unix Domain Socket，未发布或不可达时回退到本地回环 WebSocket（`127.0.0.1:<port>`）。
- **显式 `--host`**：支持 Unix Socket 路径（`/path/to/socket` 或 `unix:///path/to/socket`）以及明文 WebSocket / TCP 地址（`ws://host:port/ws`、`tcp://host:port`、`host:port`）。

### 全局选项

所有全局选项均可放在子命令之前或之后：

| 选项 | 说明 |
| :--- | :--- |
| `--home <PATH>` | 指定本地 Daemon 目录（默认 `~/.paseo`） |
| `--host <ENDPOINT>` | 指定显式 Daemon 连接地址 |
| `--json` | 输出 JSON（等同于 `--format json`） |
| `-o, --format <FORMAT>` | 输出格式：`table`（默认，别名 `cli`）、`json` 或 `yaml` |
| `-q, --quiet` | 精简输出（仅输出 ID，便于脚本管道组合） |
| `--no-headers` | 表格输出时省略表头 |
| `--no-color` | 关闭彩色输出 |
| `-v, --version` | 输出版本号 |
| `-h, --help` | 查看帮助 |

---

## 3. 首次配置与配对（`onboard`）

`rust-paseo onboard` 一站式完成 `<home>/config.json` 初始化、守护进程启动（或热重载/重启）以及 [`app.paseo.sh`](https://app.paseo.sh) 客户端配对信息输出。

### 仅本地隔离体验（不连外部中继）

适合在不触碰现有 `~/.paseo` 与默认端口 `6767` 的前提下快速试用：

```bash
rust-paseo onboard --home /tmp/paseo-dev --listen 127.0.0.1:6768 --no-relay
```

### 启用 Noise E2EE 中继并配对 `app.paseo.sh`

启用端到端加密中继，并打印配对链接（在宽度足够的 TTY 终端中同时渲染二维码）：

```bash
rust-paseo onboard --home ~/.paseo --port 6767 --relay
```

自动化脚本可结合 `--json` 获取结构化结果：

```bash
rust-paseo onboard --home /tmp/paseo-dev --port 0 --relay --json
```

### `onboard` 参数一览

| 参数 | 说明 |
| :--- | :--- |
| `--listen <ADDR>` | 本地回环监听地址，如 `127.0.0.1:6768`（与 `--port` 互斥） |
| `--port <PORT>` | `127.0.0.1` 监听端口；`0` 表示自动分配空闲端口（与 `--listen` 互斥） |
| `--relay` | 启用 Noise E2EE 中继配对 |
| `--no-relay` | 关闭中继配对 |
| `--no-mcp` | 关闭 Daemon 的 Agent MCP HTTP 端点 |
| `--hostnames <HOSTS>` | 逗号分隔的允许主机名（如 `myhost,.example.com`），或 `true` 表示不限 |
| `--timeout <SECONDS>` | 等待 Daemon 就绪的最大秒数（默认 `600`） |
| `--voice <MODE>` | 写入配置中的语音开关偏好：`ask`（默认）、`enable` 或 `disable` |

> **幂等重入**：重复执行 `onboard` 时，若最终配置文档未变化，不会覆写 `config.json`（保持 mtime、inode 与身份不变）；若 Daemon 已在运行，优先发起 `daemon.config.reload` 热重载，仅在变更字段要求重启时才安全重启。
>
> **安全提醒**：请像密码一样妥善保管输出的配对链接，任何持有该链接的人都可以将客户端配对到你的 Daemon。

---

## 4. 守护进程生命周期与部署运维

### 使用 `rust-paseo daemon` 启停与管理

```bash
# 后台启动（将 PID/Socket 写入 <home>/paseo.pid，JSON 日志写入 <home>/daemon.log）
rust-paseo --home ~/.paseo daemon start --listen 127.0.0.1:6767

# 前台启动（适合 systemd 托管或终端排错）
rust-paseo --home ~/.paseo daemon start --foreground --listen 127.0.0.1:6767

# 查看状态（顶层 `status` 等价于 `daemon status`）
rust-paseo --home ~/.paseo status
rust-paseo --home ~/.paseo daemon status --json

# 优雅停止（--keep-terminals 可保留托管 PTY；--force 加快强制回收）
rust-paseo --home ~/.paseo daemon stop
rust-paseo --home ~/.paseo daemon stop --timeout 15 --kill-timeout 3 --keep-terminals

# 优雅重启（可同时修改监听地址）
rust-paseo --home ~/.paseo daemon restart --listen 127.0.0.1:6767
```

子命令参数汇总：

| 子命令 | 常用参数 |
| :--- | :--- |
| `daemon start` | `--listen <回环地址>`（默认 `127.0.0.1:0`）、`--foreground`、`--timeout <秒>`（默认 `600`） |
| `daemon stop` | `--timeout <秒>`（默认 `15`）、`--kill-timeout <秒>`（默认 `3`）、`--force`、`--keep-terminals` |
| `daemon restart` | `--listen <回环地址>`、`--timeout <秒>`（默认 `15`）、`--kill-timeout <秒>`（默认 `3`）、`--force` |
| `daemon set-password` | `--remove`（免交互清除已保存密码） |
| `daemon status` | 支持全局格式选项（`--json`、`-o yaml` 等） |

### 独立 `paseo-daemon` 二进制

如需直接运行独立的 `paseo-daemon` 进程：

```bash
paseo-daemon \
  --home /home/user/.paseo \
  --listen 127.0.0.1:6767 \
  --unix-socket /home/user/.paseo/paseo.sock \
  --worker-threads 4 \
  --pi-binary /usr/local/bin/pi \
  --claude-binary /usr/local/bin/claude \
  --codex-binary /usr/local/bin/codex
```

支持可选参数 `--mcp-listen 127.0.0.1:<port>` 与 `--worker-threads <1..256>`（默认 `4`）。`--home` 与 `--unix-socket` 必须为绝对路径，`--listen` 与 `--mcp-listen` 必须为回环地址。

### `systemd` 托管与事务式原子部署 / 回滚

可将 `systemd` 服务指向稳定的软链入口 `current/rust-paseo`：

```ini
[Unit]
Description=rust-paseo daemon
After=network-online.target

[Service]
Type=simple
ExecStart=/opt/rust-paseo/current/rust-paseo --home /home/ubuntu/.paseo daemon start --foreground --listen 127.0.0.1:6767
Restart=on-failure
RestartSec=2
Environment=PASEO_MAX_PROVIDER_PROCESSES=64

[Install]
WantedBy=default.target
```

仓库内置了经过严格校验的部署脚本 [`scripts/release/deploy.py`](../scripts/release/deploy.py)，用于在升级和回滚期间保证 CLI 与 `systemd` 共用入口的原子性与安全性：

```bash
# 安装已下载的 Release 压缩包（自动核验 SHA256、BUILD.txt、ELF 架构/动态链接器及真实启动探针）
python3 scripts/release/deploy.py --root /opt/rust-paseo install \
  --archive /tmp/rust-paseo-dl/rust-paseo-linux-x86_64.tar.gz \
  --sha256 "<SHA256SUMS 中的摘要>" \
  --commit "<40 位提交 SHA>"

# 如需同时重启 systemd 服务，追加：
#   --service rust-paseo.service --home /home/ubuntu/.paseo [--user]

# 查看当前部署状态、清理旧版本（保护当前与上一版本）或一键回滚
python3 scripts/release/deploy.py --root /opt/rust-paseo inspect
python3 scripts/release/deploy.py --root /opt/rust-paseo prune --keep 2
python3 scripts/release/deploy.py --root /opt/rust-paseo rollback
```

`deploy.py` 始终保持 `current -> entry/` 稳定，仅原子替换 `entry/rust-paseo`，所有操作与文件元数据记入 `<root>/deploy.jsonl`；若重启后健康校验失败会自动恢复上一已验证版本并拉起旧 Daemon。

---

## 5. 认证、密码管理与 Noise E2EE 中继

### 会话准入模式

在 `config.json` 的 `daemon.auth.mode` 中可配置两种准入模式：

1. **`localCredential`（默认）**：使用 `<home>/local-credential` 中自动生成的 43 字符随机令牌进行本地 CLI/SDK 鉴权（恒定时间比对）。
2. **`nodeCompatible`**：兼容官方 `app.paseo.sh` 密码登录（`daemon.auth.password` 的 bcrypt 哈希或 `PASEO_PASSWORD` 环境变量），同时继续支持本地可信客户端使用 `local-credential`。

### 密码设置与移除

```bash
# 交互式 TTY 设置密码（无回显、二次确认，bcrypt 限制最长 72 字节）
rust-paseo --home ~/.paseo daemon set-password

# 移除已持久化的密码
rust-paseo --home ~/.paseo daemon set-password --remove
```

- Daemon 运行中执行会热生效并断开失效会话；Daemon 未启动时会原子更新 `<home>/config.json` 并在下次启动生效。
- 若 Daemon 进程在 `nodeCompatible` 模式下设置了 `PASEO_PASSWORD` 环境变量，则运行时由该环境变量接管密码（在线执行 `set-password` 会返回 `PASSWORD_MANAGED_BY_ENV`）。
- CLI 访问开启了密码保护的 Daemon 时，请通过 `PASEO_PASSWORD` 环境变量传递密码；任何凭据都不会作为命令行参数传入或出现在诊断输出中。

### Noise NK 端到端加密中继

当 `daemon.relay.enabled` 为 `true` 时，Daemon 会主动向中继服务器（默认 `relay.paseo.sh:443`，TLS）建立控制/数据通道，并使用 `<home>/daemon-keypair.json` 完成 Noise NK 握手与全链路密文传输，中继节点无法窥探明文会话或凭据。

---

## 6. 项目、Agent、工作区与远端主机管理

> **兼容命名空间**：所有核心 Agent 子命令（`run`、`ls`、`logs`、`inspect`、`send`、`stop`、`archive`、`import`）均同时支持 `rust-paseo agent <子命令>` 形式（例如 `rust-paseo agent ls`）。

### 6.1 项目管理

```bash
# 注册本地目录为项目
rust-paseo project create /path/to/repo

# 查看项目列表
rust-paseo project ls
rust-paseo project ls --json

# 删除项目注册
rust-paseo project delete <project-id>
```

### 6.2 启动 Agent（`run`）

`--provider` 支持以下内置 Provider：
- `pi`（Pi CLI）
- `claude`（Claude Code CLI）
- `codex`（Codex CLI）
- `antigravity` 或 `agy`（Google Antigravity CLI）
- `opencode`（OpenCode CLI，实测 1.19.6）

将 `opencode` 加入 daemon 的 PATH。Rust Paseo 在所选 `--home` 下使用 `provider-home` 存放 OpenCode 的配置、登录和会话。若需登录，在相同环境运行 `opencode auth login`。选择 `opencode models` 输出的完整模型 ID，省略 `--model` 使用默认模型。支持 `build`（默认）与 `plan`。交互授权通过 Paseo 客户端逐次确认。

```bash
paseo_dir="$HOME/.paseo"
(
  export HOME="$paseo_dir/provider-home"
  export XDG_CONFIG_HOME="$HOME/.config" XDG_DATA_HOME="$HOME/.local/share"
  export XDG_CACHE_HOME="$HOME/.cache" XDG_STATE_HOME="$HOME/.local/state"
  opencode models
)
rust-paseo --home "$paseo_dir" run "Review this project" --provider opencode --mode plan
```


既可分别传 `--provider` 和 `--model`，也可使用 `<provider>/<model>` 简写：

```bash
# 同步运行并等待任务完成
rust-paseo run "分析 crates/paseo-git 中失败的测试用例" \
  --provider pi \
  --model claude-sonnet-4-5 \
  --thinking medium \
  --cwd /path/to/repo

# 后台异步启动（-d / --no-wait）并仅输出 Agent ID（-q）
AGENT_ID=$(rust-paseo run "实现特性 X 并补齐单元测试" \
  --provider claude \
  --title "Feature X" \
  --label team=core \
  --label ticket=42 \
  --env RUST_LOG=info \
  --no-wait -q)
```

#### 结构化输出与图片附件

```bash
# 按 JSON Schema 约束输出（需同步等待，不可与 --no-wait 同用）
rust-paseo run "汇总当前仓库所有未完成 TODO" \
  --provider codex \
  --wait-timeout 2m \
  --output-schema ./schema.json \
  --json

# 附带多模态图片输入
rust-paseo run "检查这张页面截图的排版问题" \
  --provider agy \
  --image ./screenshot.png
```

#### Git Worktree 隔离开发

启动 Agent 时自动创建独立 Git Worktree，互不干扰：

```bash
# 从基准分支切出新分支并创建 Worktree
rust-paseo run "重构存储层分片索引" \
  --provider pi \
  --cwd /path/to/repo \
  --new-workspace worktree \
  --worktree-mode branch-off \
  --base main \
  --new-branch feat/storage-index \
  --worktree-slug storage-index \
  --no-wait

# 检出已有分支到独立 Worktree
rust-paseo run "评审已有分支改动" \
  --provider claude \
  --cwd /path/to/repo \
  --new-workspace worktree \
  --worktree-mode checkout-branch \
  --branch fix/ws-reconnect

# 直接检出 Pull Request 到独立 Worktree
rust-paseo run "评审 PR #128" \
  --provider codex \
  --cwd /path/to/repo \
  --new-workspace worktree \
  --worktree-mode checkout-pr \
  --pr-number 128 \
  --forge github
```

`run` 完整选项：`--provider`、`--model`、`--thinking`、`--mode`、`--title`（别名 `--name`）、`--cwd`、`--workspace <id>`、`--new-workspace <local|worktree>`、`--worktree <slug>`、`--worktree-mode <branch-off|checkout-branch|checkout-pr>`、`--worktree-slug <slug>`、`--new-branch <name>`、`--base <branch>`、`--branch <name>`、`--pr-number <n>`、`--forge <name>`、`--image <path>`（可重复）、`--env KEY=VALUE`（可重复）、`--label KEY=VALUE`（可重复）、`-d/--no-wait`（别名 `--background` / `--detach`）、`--wait-timeout <时长>`（如 `500ms`、`30s`、`5m`、`1h`）、`--output-schema <路径或 JSON>`。

### 6.3 列表、详情与时间线日志

`<agent-id>` 支持完整 ID 或唯一前缀匹配：

```bash
# 列出当前活跃 Agent
rust-paseo ls

# 查看全部（含已归档/全局/后台）并按标签筛选
rust-paseo ls --all --global --background --label team=core --json

# 查看 Agent 详细状态与元数据
rust-paseo inspect <agent-id>
rust-paseo inspect <agent-id> --json

# 读取最近 50 条时间线事件
rust-paseo logs <agent-id> --tail 50

# 实时跟踪日志，支持 RFC3339 起始时间与关键字过滤
rust-paseo logs <agent-id> --follow --since 2026-12-25T00:00:00Z --filter error
```

### 6.4 追问、停止、归档与外部会话导入

`send --no-wait` 等待守护进程确认接收，随后返回，无需等到 Agent 完成任务。连接、查询和确认共用 25 秒。CLI 不会自动重试发送。

- 支持提前确认的守护进程最多等待 20 秒。若此时 provider 仍未确认启动，CLI 可返回 `admitted`（已写入时间线）或 `queued`（已写入队列），并附带 `messageId`。请用该 ID 在队列和时间线中查看启动结果，避免重复发送。
- `SEND_ADMISSION_TIMEOUT` 表示本次请求在守护进程接收消息前超时。报错会标明所处阶段，例如 `agent_lock`（等待 Agent 锁）或 `process_admission`（等待进程名额）。
- 若 `SEND_ACK_TIMEOUT` 中带有 `messageId`，消息可能已经送达。写队列（`queue_write`）或写时间线（`timeline_write`）的操作可能在 CLI 退出后完成。请先用该 ID 核对 Agent 的队列和时间线，再决定是否重发。

守护进程达到确认期限时，可在 `daemon.log` 中查找 `agent_send_ack` 事件。按 Agent ID 和请求 ID 找到本次发送，再查看所处阶段、阶段耗时（`phase_ms`）、总耗时（`elapsed_ms`）和结果。消息落盘后，守护进程可能仍在保存 provider 会话信息（`resume_write`）、向 provider 适配器提交提示词（`prompt_submit`）、等待首轮确认（`first_turn`），或记录确认结果（`confirmation_write`）。如果启动已失败、清理仍在进行（`failure_cleanup`），CLI 会报告该失败。

如果超过确认期限后仍有工作未完成，守护进程会继续持有该 Agent 的锁。按 Agent ID 和请求 ID 将后续事件与 `agent_send_ack` 配对。等待锁时已撤回的请求没有后续事件。

- 如果 30 秒后仍未完成，`agent_send_pending` 会记录当时的阶段和该阶段已用时间。守护进程从开始处理发送请求时计时，调用方可能在连接或查询时就已开始计时。该事件只记录一次，不会取消发送或触发第二次回复。
- 工作完成后，`agent_send_finished` 记录最耗时的阶段及其完整耗时（`phase`、`phase_ms`）、发送总耗时（`elapsed_ms`）和最终发送结果。`accepted` 表示已确认接收消息，Agent 可能仍在运行。

如果后续 `stop` 在 `agent_lock` 等待，可对照同一 Agent 的发送事件和停止事件的时间戳。两条命令各有自己的请求 ID。如果旧版守护进程只记录了 `agent_stop`，仅凭等锁时长无法确定发送卡在哪一步。

- 直接发送时，守护进程先等待进程名额（`process_admission`），消息落盘后再准备 provider（`provider_prepare`），例如检查 Pi 会话文件。进入 `startup_queue` 时，消息已落盘，守护进程正在等待启动名额，尚未启动新进程。
- 新建会话的握手记为 `provider_handshake`，恢复会话的握手记为 `resume_handshake`。两者都包括进程启动和首次交互，例如 Pi 的 `get_state` 或 Codex 的 `thread/resume`。
- `session_validation` 表示握手后的校验，包括核对 Pi 会话身份和会话文件。如果守护进程在确认期限前发现校验失败，即使仍在关闭会话，CLI 也会报告失败。
- 在 `prompt_submit` 阶段，Pi 可能仍在向进程管道写入数据，Codex 适配器可能仍在将命令放入队列。写入或入队完成后，守护进程进入 `first_turn` 阶段，等待 provider 确认首轮请求。

```bash
# 向运行中或已完成会话发送追加指令（支持位置参数、--prompt 或 --prompt-file）
rust-paseo send <agent-id> "请为边界条件补齐回归测试"
rust-paseo send <agent-id> --prompt-file ./next-step.md --behavior steer --no-wait

# --behavior 可选：queue（排队）| steer（引导）| interrupt（立即打断）
rust-paseo send <agent-id> "先暂停重构，优先修复失败单测" --behavior interrupt

# 停止单个 Agent、某目录下全部 Agent 或全部运行中 Agent
rust-paseo stop <agent-id>
rust-paseo stop --cwd /path/to/repo
rust-paseo stop --all

# 归档会话（--force 可强制归档活跃会话）
rust-paseo archive <agent-id>
rust-paseo archive <agent-id> --force

# 导入已有外部 Provider 会话
rust-paseo import <external-session-id> --provider claude --cwd /path/to/repo --label imported=true
```

### 6.5 工作区与远端主机管理

```bash
# 查看和归档工作区
rust-paseo workspace ls
rust-paseo workspace ls --background --json
rust-paseo workspace archive <workspace-id>

# 管理远端 Host 注册表
rust-paseo host ls
rust-paseo host add ws://127.0.0.1:6768/ws --label dev-box --meta env=staging
rust-paseo host inspect <registration-id>
rust-paseo host update <registration-id> --label prod-preview --meta region=us
rust-paseo host disable <registration-id>
rust-paseo host enable <registration-id>
rust-paseo host rm <registration-id>
```

---

## 7. 配置文件（`config.json`）、磁盘目录与环境变量

### `<home>/config.json` 配置示例

```json
{
  "version": 1,
  "app": {
    "baseUrl": "https://app.paseo.sh"
  },
  "daemon": {
    "listen": "127.0.0.1:6767",
    "hostnames": ["myhost.local"],
    "cors": {
      "allowedOrigins": ["https://app.paseo.sh"]
    },
    "auth": {
      "mode": "localCredential"
    },
    "relay": {
      "enabled": true,
      "endpoint": "relay.paseo.sh:443",
      "publicEndpoint": "relay.paseo.sh:443",
      "useTls": true,
      "publicUseTls": true,
      "requireProtectedSecurity": false
    },
    "mcp": {
      "enabled": true
    }
  },
  "features": {
    "dictation": { "enabled": false },
    "voiceMode": { "enabled": false }
  }
}
```

- 需要通过 `app.paseo.sh` 使用密码登录时，将 `daemon.auth.mode` 设为 `"nodeCompatible"`，并通过 `rust-paseo daemon set-password` 或 `PASEO_PASSWORD` 设置密码。
- 自建中继服务可自定义 `daemon.relay.endpoint` / `publicEndpoint`（`host:port` 格式）与 `useTls` / `publicUseTls`。

### `<home>` 磁盘目录结构（兼容 `~/.paseo`）

| 路径 | 作用 |
| :--- | :--- |
| `config.json` | Daemon、中继、认证、CORS 与应用配置（权限 `0600`） |
| `local-credential` | 自动生成的 43 字符本地 CLI/SDK 鉴权令牌 |
| `daemon-keypair.json` | 持久化的 Noise NK 端到端加密身份密钥对 |
| `server-id` | 稳定的 Daemon 服务身份标识 |
| `paseo.pid` / `paseo.pid.lock` | 活跃守护进程所有权记录（PID、监听地址、Unix Socket、启动时钟与 Boot ID） |
| `daemon.log` | 守护进程后台日志 Worker 写入的结构化 JSON 生命周期日志 |
| `projects/`、`workspaces/`、`agents/` | 持久化的项目/工作区注册表、Agent 元数据与追加写时间线日志 |
| `creations/` | 幂等创建声明记录（内置 TTL GC 自动清理，避免小文件堆积） |

### 环境变量一览

| 变量名 | 生效端 | 默认值 / 范围 | 说明 |
| :--- | :--- | :--- | :--- |
| `PASEO_HOME` | CLI | `~/.paseo` | 默认本地 Daemon 目录 |
| `PASEO_HOST` | CLI | — | 默认显式 Daemon 地址（与 `PASEO_HOME` 同时存在时需用 `--home`/`--host` 消歧） |
| `PASEO_PASSWORD` | Daemon 与 CLI | — | Daemon：`nodeCompatible` 模式下覆盖配置密码；CLI：向密码保护的 Daemon 提供密码 |
| `PASEO_MAX_PROVIDER_PROCESSES` | Daemon | `64`（`1..=256`） | 最大并发运行的 Provider 子进程数 |
| `PASEO_MAX_PROVIDER_STARTUPS` | Daemon | `4`（`1..=256`） | 最大并发启动握手中的 Provider 进程数 |
| `PASEO_PROVIDER_STARTUP_TIMEOUT_SECS` | Daemon | `45`（`5..=300`） | 单个 Provider 子进程启动握手超时时间（秒） |
| `PASEO_AGENT_ID` | CLI（嵌套调用） | — | 运行中 Agent 内部再次调用 `rust-paseo` 时标识调用方 Agent |
| `PASEO_WORKSPACE_ID` | CLI（嵌套调用） | — | 运行中 Agent 内部调用时的默认工作区上下文 |

---

## 8. 诊断体检（`doctor`）、平滑迁移与常见问题

### 运行 `doctor` 诊断

`rust-paseo doctor` 执行只读检查，绝不修改任何配置或状态；若存在 `error` 级别项则以非零状态码退出：

```bash
# 完整体检（本地目录 + 进程 + 磁盘 + Provider + 在线 Daemon + 中继状态）
rust-paseo --home ~/.paseo doctor

# 仅离线体检（跳过 Daemon 与中继网络探测）
rust-paseo --home ~/.paseo doctor --offline --json
```

检查项说明：
- `home`：目录存在性、读写权限（组/其他用户可写会告警）及 `config.json` / `daemon-keypair.json` 合法性。
- `processes`：校验 `<home>/paseo.pid` 进程所有权与存活状态（识别残留 PID 记录）。
- `disk`：检查可用磁盘空间（低于 `1 GiB` 或剩余 `< 5%` 告警）。
- `providers`：扫描 `PATH` 中可用的 Provider 可执行文件（`pi`、`claude`、`codex`）。
- `daemon`：验证本地/目标 Daemon 连通性与协议握手。
- `relay`：读取在线 Daemon 的中继连接状态。

### 从原版 Node Paseo 平滑迁移

1. **先备份**现有 `~/.paseo`：
   ```bash
   cp -a ~/.paseo ~/.paseo.backup-$(date +%Y%m%d)
   ```
2. **隔离预演**：在独立临时目录和端口验证 `onboard` 与 `doctor`：
   ```bash
   rust-paseo onboard --home /tmp/paseo-preview --listen 127.0.0.1:6768 --no-relay
   rust-paseo --home /tmp/paseo-preview doctor
   rust-paseo --home /tmp/paseo-preview daemon stop
   ```
3. **正式切换**：停止原版 Node Paseo 后，直接用 `rust-paseo` 接管 `~/.paseo`：
   ```bash
   rust-paseo --home ~/.paseo daemon start --listen 127.0.0.1:6767
   rust-paseo --home ~/.paseo doctor
   ```
   原有 `daemon-keypair.json`、`local-credential`、项目、工作区和历史会话均可直接复用。
4. **回退方式**：执行 `rust-paseo --home ~/.paseo daemon stop` 停止 Rust 守护进程并重新拉起原版 Node Paseo（必要时恢复备份目录）。

### 常见错误码与排查

| 错误码 | 原因 | 解决方法 |
| :--- | :--- | :--- |
| `TARGET_AMBIGUOUS` | 同时指定了 `--home` 与 `--host`（或同时设置了 `PASEO_HOME` 与 `PASEO_HOST`） | 显式只传一个目标选择器 |
| `DAEMON_NOT_RUNNING` | `<home>/paseo.pid` 中无活跃守护进程 | 执行 `rust-paseo --home <path> daemon start` 启动 |
| `INVALID_LISTEN` / `ONBOARD_INVALID_LISTEN` | 监听地址不是回环地址（如 `0.0.0.0:6767`） | 改为回环地址（`127.0.0.1:<port>` 或 `[::1]:<port>`），远程访问请走 Noise E2EE 中继或 SSH 隧道 |
| `AUTH_REQUIRED` / `AUTH_FAILED` | 缺少凭据或密码不正确 | 检查 `<home>/local-credential` 权限，或在密码模式下设置正确的 `PASEO_PASSWORD` |
| `PASSWORD_MANAGED_BY_ENV` | Daemon 由 `PASEO_PASSWORD` 接管密码时调用了 `daemon set-password` | 取消 Daemon 环境的 `PASEO_PASSWORD` 后重启，或直接更新该环境变量 |
| `TRANSPORT_UNSUPPORTED` | `--host` 使用了当前构建不支持的协议前缀 | 使用 Unix Socket 路径、`ws://`、`tcp://` 或 `host:port` |

---

## 9. Rust 客户端 SDK（`paseo-client`）

本仓库在 [`sdk/rust/`](../sdk/rust/README.md) 下提供了独立的本地 Tokio Rust 客户端 SDK，基于 `paseo-protocol` v0.21.0 契约，支持托管目录订阅（`Directory::Workspaces` / `Directory::Agents`）、自动退避重连与有界并发 RPC：

```rust
use paseo_client::{Client, Config, Directory, Event};
use serde_json::json;
use std::{net::SocketAddr, time::Duration};

async fn inspect(addr: SocketAddr, token: &str) -> paseo_client::Result<()> {
    let config = Config::new(addr).with_local_credential(token);
    let (client, mut events) = Client::connect_watching(config, Directory::Workspaces).await?;
    if let Some(Event::Snapshot(page)) = events.recv().await {
        println!("当前页工作区数: {}", page["entries"].as_array().unwrap().len());
    }
    let projects = client
        .rpc(json!({"type": "project.list.request"}), Duration::from_secs(5))
        .await?;
    println!("项目数: {}", projects["projects"].as_array().unwrap().len());
    client.close().await;
    Ok(())
}
```

完整接口语义、断线重连保证与验收脚本说明见 [`sdk/rust/README.md`](../sdk/rust/README.md)。
