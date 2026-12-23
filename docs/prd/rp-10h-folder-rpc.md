# RP-10H：接通只读目录浏览 RPC

## 基线与边界

对照 `target/upstream-ref/latest/node_modules/@getpaseo/` 的 v0.21.0 client、protocol、server。`DaemonClient.listDirectory(cwd, path, requestId)` 发送 `file_explorer_request`，`mode: "list"`，按 requestId 收到 `file_explorer_response`。本任务只接通只读 list，不开放文件内容、写入、订阅或二进制传输。

- 请求必须来自活跃、已凭本地 credential 或 password 鉴权且具 `workspace.read` 的会话。
- 无权限、畸形请求和未支持的 `file` 模式拒绝；有效 list 的枚举错误按 SDK 约定写入响应 `error`。
- 复用 `folder_list::list_directory` 的路径边界、隐藏项、实时元数据、顺序与资源限制；目标和子项均拒绝 daemon state 路径。不得在路由中二次 stat 或另行排序。
- 只改 `crates/paseo-daemon/src/dispatch.rs`、`crates/paseo-daemon/src/folder_routes.rs`、`crates/paseo-daemon/tests/folder_rpc.rs` 与本 PRD。

## 验收

```sh
scripts/cargo-queued test --offline --locked -p paseo-daemon --test folder_rpc -- --test-threads=1
```

测试使用临时 home、合成目录和 `127.0.0.1:0`，覆盖鉴权、请求关联、空目录、中文/隐藏项、改名重建、错误响应、越界链接与 daemon state 保护。可通过 `PASEO_FOLDER_LIST_ORACLE` 在同一临时目录对拍 Node v0.21.0 `file-explorer/service.js`。

## 历史差异

原先路由与 Rust 枚举、SDK 的 WS 转发一致，但固定亚毫秒 mtime 与官方 `listDirectoryEntries` 有 4/5 组差异。旧枚举在 `folder_list.rs` 用 `SecondsFormat::Millis` 截断后排序，官方则先以浮点 `stats.mtimeMs` 执行 `Math.round`，再转 ISO 时间。

该根因已在 RP-9T 修复（主干提交 `838ebeb4`）：枚举层从同一份 metadata 计算 Node 等价毫秒并用该值输出/排序，路由不重复读取文件。固定 `whole/split/tie/adjacent/carry` 五组和 epoch 前负半毫秒均已在 daemon 模块测试及真实 Node v0.21.0 same-tree oracle 中通过。

## 当前主干复验（2026-12-24）

- `folder_rpc` 真实回环 WS 测试：4/4 通过，覆盖鉴权拒绝、请求并发关联、重建刷新、错误分类、越界链接和 daemon state。
- `folder_rpc` 五组固定时间/SDK 对账扩展：随该提交进入主干后复验。其期望来自同树 Node oracle；枚举核心已先修复。
- RP-9T 模块测试 6/6、严格 daemon lib Clippy、fmt 检查均通过。
- 测试未使用生产 home、6767、真实模型或生产 Relay。

## 路径台账

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-10h-folder-rpc.md` | 范围、合同与复验记录 |
| `crates/paseo-daemon/src/dispatch.rs` | file explorer 请求分派 |
| `crates/paseo-daemon/src/folder_routes.rs` | 鉴权、协议映射与状态目录保护 |
| `crates/paseo-daemon/tests/folder_rpc.rs` | 隔离真实 WS 与 SDK/Node oracle 测试 |
