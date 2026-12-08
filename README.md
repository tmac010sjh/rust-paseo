# rust-paseo

纯 Rust 高并发 Paseo 重写工程（核心兼容版，面向 `@getpaseo/*` v0.18.2 协议与官方 `app.paseo.sh` 客户端）。

- 核心需求：[docs/prd/rust-paseo-core.md](docs/prd/rust-paseo-core.md)
- 并行控制台需求：[docs/prd/rust-paseo-parallel-web.md](docs/prd/rust-paseo-parallel-web.md)
- 路线图：[docs/ROADMAP.md](docs/ROADMAP.md)
- 统一门户入口：`https://one.215566.xyz/app/rust-paseo/`（本地 `127.0.0.1:8812`）

## Workspace Crates
- `paseo-protocol`：核心协议 Schema 与消息类型
- `paseo-relay`：Noise E2EE 与中继传输通道
- `paseo-storage`：`~/.paseo` 兼容存储、分片索引与 `creations/` TTL 清理
- `paseo-git`：有界异步 Git/Worktree/Diff 服务与缓存
- `paseo-pty`：原生 Rust PTY 终端会话管理
- `paseo-providers`：`pi` / `claude` / `codex` Agent Provider 适配器
- `paseo-daemon`：多线程 Tokio 高并发 Daemon 服务
- `paseo-cli`：纯 Rust `paseo` 单二进制 CLI
