# rust-paseo

纯 Rust 高并发 Paseo 重写工程（核心兼容版，面向 `@getpaseo/*` v0.18.2 协议与官方 `app.paseo.sh` 客户端）。

- 核心需求：[docs/prd/rust-paseo-core.md](docs/prd/rust-paseo-core.md)
- 并行控制台需求：[docs/prd/rust-paseo-parallel-web.md](docs/prd/rust-paseo-parallel-web.md)
- 路线图：[docs/ROADMAP.md](docs/ROADMAP.md)
- 统一门户入口：`https://one.culab.top/app/rust-paseo/`（本地 `127.0.0.1:8812`）

## Workspace Crates
- `paseo-protocol`：核心协议 Schema 与消息类型
- `paseo-relay`：Noise E2EE 与中继传输通道
- `paseo-storage`：`~/.paseo` 兼容存储、分片索引与 `creations/` TTL 清理
- `paseo-git`：有界异步 Git/Worktree/Diff 服务与缓存
- `paseo-pty`：原生 Rust PTY 终端会话管理
- `paseo-providers`：`pi` / `claude` / `codex` Agent Provider 适配器
- `paseo-daemon`：多线程 Tokio 高并发 Daemon 服务
- `paseo-cli`：纯 Rust `paseo` 单二进制 CLI

## 本机自动发布

Oracle 上的 systemd 定时器检查私有仓库 `main`。开机约 2 分钟后首次检查，每次任务结束约 5 分钟后再查。其他机器推送也会触发。编译使用本机 CPU，不占用 GitHub Actions 托管计算额度。两个 Linux GNU 包分别为 `rust-paseo-linux-aarch64.tar.gz` 和 `rust-paseo-linux-x86_64.tar.gz`，另有 `SHA256SUMS`。ARM64 原生运行，AMD64 交叉编译后由 QEMU 验证。每个 `main-<完整提交 SHA>` 标签对应其源码，Latest 指向主线上最新的成功版本。补发旧提交不会回退 Latest。

在这台 Oracle 上首次启用时，请在推送第一个待发版提交前执行安装脚本。它复用 `ubuntu` 的 SSH 和 `gh` 授权，检查两个 Rust GNU target 和 AMD64 交叉工具链，并校验、安装发布专用的静态 QEMU 10.2.1。

```bash
sudo -n scripts/release/install.sh
```

初次安装把当时的远端 `main` 写为基线，历史提交不回填。之后按第一父链从旧到新发布，合并提交只发一次。服务恢复时从 `/var/lib/rust-paseo-release/state.json` 的游标继续，重复安装会保留状态。发现无法衔接的主线改写时，服务报错并停止推进游标。控制器与构建脚本由安装脚本复制到 `/usr/local/libexec/rust-paseo-release/`，更新发布逻辑后需在本机重新执行安装脚本。

构建和 CLI 验证在 `rust-paseo-build` 专用账户的断网单元中运行，使用临时 Home、`CARGO_INCREMENTAL=0` 和磁盘缓存 `target/wt-main-release`。`cargo build --frozen` 要求已缓存锁定依赖，新增依赖时需补齐专用 `cargo/registry`。构建或验证失败不会发布。上传到草稿的三个附件都通过大小和 SHA256 比对后才发布。首次失败后最多再自动重试 4 次，持续失败的提交会被隔离，后续修复可以继续发布。`retry` 仅接受有失败记录的完整 SHA。

有仓库读取权限的用户可用 GitHub CLI 下载 Latest 并校验。

```bash
cd "$(mktemp -d)"
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS
# 例如解压 ARM64 成品
tar -xzf rust-paseo-linux-aarch64.tar.gz
```

### 运维与排查

```bash
sudo -n /usr/bin/python3 /usr/local/libexec/rust-paseo-release/release.py status
sudo -n systemctl status rust-paseo-main-release.timer rust-paseo-main-release.service --no-pager
sudo -n journalctl -u rust-paseo-main-release.service -u 'rust-paseo-main-build-*' --since today --no-pager
sudo -n systemctl start rust-paseo-main-release.service  # 立即检查
sudo -n /usr/bin/python3 /usr/local/libexec/rust-paseo-release/release.py pause
sudo -n /usr/bin/python3 /usr/local/libexec/rust-paseo-release/release.py resume
sudo -n /usr/bin/python3 /usr/local/libexec/rust-paseo-release/release.py retry "$sha"
```

PRD 与行为契约：[本机自动发布 PRD](docs/prd/rust-paseo-release.md)。
